"""Fail-closed and local round-trip model persistence tests."""

import unittest
import os
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession

from jobs.ml.model_utils import (
    load_pipeline_model,
    save_pipeline_hdfs,
    save_pipeline_local,
    write_hdfs_json,
    write_predictions_hdfs,
)
from jobs.ml.feature_pipeline import build_feature_pipeline
from jobs.ml.persist_model import persist_selected_pipeline


class MLPersistenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("MLPersistenceUnitTests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.catalogImplementation", "in-memory")
            .config("spark.sql.warehouse.dir", "file:/tmp/flight-delay-unit-test-warehouse")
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

    def test_manifest_json_round_trips_through_local_hadoop_filesystem(self):
        """Exercise the JVM FileSystem write path without an HDFS cluster."""
        payload = {"run_id": "local-test", "threshold": 0.45, "features": ["airline"]}
        with TemporaryDirectory(prefix="flight-delay-manifest-") as directory:
            destination = (Path(directory) / "manifest.json").as_uri()
            written = write_hdfs_json(
                self.spark, destination, payload, write_authorized=True
            )
            contents = "\n".join(
                row["value"] for row in self.spark.read.text(destination).collect()
            )

        self.assertEqual(written, len((json.dumps(payload, sort_keys=True, indent=2) + "\n").encode("utf-8")))
        self.assertEqual(json.loads(contents), payload)

    def test_hdfs_model_persistence_entrypoint_requires_approval_before_reading_report(self):
        with self.assertRaisesRegex(PermissionError, "explicit approval"):
            persist_selected_pipeline(
                "/does/not/exist.json",
                "hdfs://namenode:9000/flight-delay/models/v1",
            )


if __name__ == "__main__":
    unittest.main()
