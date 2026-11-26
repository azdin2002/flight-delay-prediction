"""Fail-closed and local round-trip model persistence tests."""

import unittest
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from pyspark.ml import Pipeline
from pyspark.ml.classification import DecisionTreeClassifier, LogisticRegression
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession

from jobs.ml.model_utils import (
    balanced_class_weights,
    load_pipeline_model,
    save_pipeline_hdfs,
    save_pipeline_local,
    write_predictions_hdfs,
    with_class_weights,
)
from jobs.ml.feature_pipeline import build_feature_pipeline
from jobs.ml.persist_model import persist_selected_pipeline, validate_fitted_model
from jobs.ml.model_manifest import build_manifest
from test_ml_model_manifest import _normalize


class MLPersistenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("MLPersistenceUnitTests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")
        source = cls.spark.createDataFrame(
            [
                ("A", 1.0, 0.0),
                ("A", 2.0, 0.0),
                ("B", 8.0, 1.0),
                ("B", 9.0, 1.0),
            ],
            "category string, numeric double, label double",
        )
        preprocessing = Pipeline(
            stages=[
                StringIndexer(
                    inputCol="category", outputCol="category_index", handleInvalid="keep"
                ),
                OneHotEncoder(
                    inputCols=["category_index"],
                    outputCols=["category_vector"],
                    handleInvalid="keep",
                    dropLast=False,
                ),
                VectorAssembler(
                    inputCols=["category_vector", "numeric"],
                    outputCol="features",
                ),
            ]
        )
        cls.model = Pipeline(stages=[*preprocessing.getStages(), LogisticRegression(
            featuresCol="features", labelCol="label", maxIter=3
        )]).fit(source)
        cls.sample = source.drop("label")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_local_pipeline_save_load_reproduces_predictions_and_refuses_overwrite(self):
        with TemporaryDirectory(prefix="flight-delay-ml-model-") as directory:
            destination = str(Path(directory) / "pipeline")
            uri = save_pipeline_local(self.model, destination)
            loaded = load_pipeline_model(uri)
            original = self.model.transform(self.sample).select("prediction", "probability").collect()
            restored = loaded.transform(self.sample).select("prediction", "probability").collect()

            self.assertTrue(str(uri).startswith("file://"))
            self.assertEqual(original, restored)
            with self.assertRaisesRegex(FileExistsError, "refusing to overwrite"):
                save_pipeline_local(self.model, destination)

    def test_full_preprocessing_and_classifier_pipeline_round_trips(self):
        source = self.spark.createDataFrame(
            [
                ("AA", "JFK", "LAX", 6, 1, 1, 8, 30, 2475, 0.0),
                ("AA", "JFK", "LAX", 6, 2, 2, 9, 0, 2475, 0.0),
                ("WN", "SFO", "SEA", 7, 3, 3, 10, 15, 679, 1.0),
                ("WN", "SFO", "SEA", 7, 4, 4, 11, 30, 679, 1.0),
            ],
            "airline string, origin_airport string, destination_airport string, "
            "month int, day int, day_of_week int, scheduled_hour int, "
            "scheduled_minute int, distance int, is_delayed double",
        )
        preprocessing = build_feature_pipeline().fit(source)
        transformed = preprocessing.transform(source)
        classifier = LogisticRegression(
            featuresCol="features", labelCol="is_delayed", maxIter=3
        ).fit(transformed)
        full_model = PipelineModel(stages=[*preprocessing.stages, classifier])
        sample = source.drop("is_delayed")

        with TemporaryDirectory(prefix="flight-delay-full-ml-model-") as directory:
            destination = str(Path(directory) / "pipeline")
            uri = save_pipeline_local(full_model, destination)
            loaded = load_pipeline_model(uri)
            before = full_model.transform(sample).select("prediction", "probability").collect()
            after = loaded.transform(sample).select("prediction", "probability").collect()

        self.assertEqual(before, after)

    def test_selected_tree_pipeline_matches_manifest_contract(self):
        source = self.spark.createDataFrame(
            [
                ("AA", "JFK", "LAX", 6, 1, 1, 8, 30, 2475, 0.0),
                ("AA", "JFK", "LAX", 6, 2, 2, 9, 0, 2475, 0.0),
                ("WN", "SFO", "SEA", 7, 3, 3, 10, 15, 679, 1.0),
                ("WN", "SFO", "SEA", 7, 4, 4, 11, 30, 679, 1.0),
            ],
            "airline string, origin_airport string, destination_airport string, "
            "month int, day int, day_of_week int, scheduled_hour int, "
            "scheduled_minute int, distance int, is_delayed double",
        )
        prepared = with_class_weights(source, balanced_class_weights({0: 2, 1: 2}))
        preprocessing = build_feature_pipeline().fit(prepared)
        transformed = preprocessing.transform(prepared)
        tree = DecisionTreeClassifier(
            featuresCol="features",
            labelCol="is_delayed",
            maxDepth=6,
            maxBins=32,
            minInstancesPerNode=100,
            seed=20261124,
            weightCol="class_weight",
        ).fit(transformed)
        full_model = PipelineModel(stages=[*preprocessing.stages, tree])
        manifest = build_manifest(_normalize())
        manifest["features"]["assembled_vector_size"] = int(
            transformed.select("features").first()["features"].size
        )
        validate_fitted_model(full_model, manifest)

    def test_hdfs_model_write_fails_closed_without_authorization(self):
        writer = Mock()
        model = Mock()
        model.write.return_value = writer

        with self.assertRaisesRegex(PermissionError, "explicit authorization"):
            save_pipeline_hdfs(model, Mock(), "hdfs://namenode:9000/flight-delay/models/v1")

        model.write.assert_not_called()

    def test_hdfs_model_write_refuses_existing_target(self):
        model = Mock()
        with patch.dict(os.environ, {"HADOOP_USER_NAME": "hadoop"}):
            with patch("jobs.ml.model_utils.hdfs_path_exists", return_value=True):
                with self.assertRaisesRegex(FileExistsError, "refusing to overwrite"):
                    save_pipeline_hdfs(
                        model,
                        Mock(),
                        "hdfs://namenode:9000/flight-delay/models/v1",
                        write_authorized=True,
                    )
        model.write.assert_not_called()

    def test_hdfs_model_write_requires_hadoop_identity(self):
        model = Mock()
        with patch.dict(os.environ, {"HADOOP_USER_NAME": "spark"}):
            with self.assertRaisesRegex(PermissionError, "hadoop identity"):
                save_pipeline_hdfs(
                    model,
                    Mock(),
                    "hdfs://namenode:9000/flight-delay/models/v1",
                    write_authorized=True,
                )
        model.write.assert_not_called()

    def test_hdfs_prediction_write_fails_closed_without_authorization(self):
        predictions = Mock()
        with self.assertRaisesRegex(PermissionError, "explicit authorization"):
            write_predictions_hdfs(
                predictions,
                Mock(),
                "hdfs://namenode:9000/flight-delay/predictions/v1",
            )
        predictions.write.assert_not_called()

    def test_hdfs_model_persistence_entrypoint_requires_approval_before_reading_report(self):
        with self.assertRaisesRegex(PermissionError, "explicit approval"):
            persist_selected_pipeline(
                "/does/not/exist-training.json",
                "/does/not/exist-reconstructed.json",
                "/does/not/exist-model",
                "hdfs://namenode:9000/flight-delay/models/v1",
            )


if __name__ == "__main__":
    unittest.main()
