"""Inference schema and pre-departure eligibility tests."""

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pyspark
from pyspark.ml import PipelineModel
from pyspark.ml.classification import LogisticRegression
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from jobs.etl.transform_flights import EXPECTED_SOURCE_SCHEMA, transform_flights
from jobs.ml.feature_pipeline import build_feature_pipeline, prepare_ml_training_data
from jobs.ml.predict_flights import (
    PREDICTION_OUTPUT_COLUMNS,
    predict_curated_flights,
)
from jobs.ml.model_manifest import build_manifest
from test_ml_model_manifest import _normalize


SOURCE_SCHEMA = StructType(
    [
        StructField(
            name,
            IntegerType() if data_type == "int" else StringType(),
            nullable=True,
        )
        for name, data_type in EXPECTED_SOURCE_SCHEMA
    ]
    + [StructField("_source_file_path", StringType(), nullable=True)]
)


def flight(**overrides):
    source_path = overrides.pop(
        "_source_file_path",
        "file:///synthetic/flights/part-00000.csv",
    )
    row = {
        "year": 2015,
        "month": 6,
        "day": 15,
        "day_of_week": 1,
        "airline": "AA",
        "flight_number": 123,
        "tail_number": "N123AA",
        "origin_airport": "JFK",
        "destination_airport": "LAX",
        "scheduled_departure": 1530,
        "departure_time": 1528,
        "departure_delay": -2,
        "taxi_out": 12,
        "wheels_off": 1540,
        "scheduled_time": 330,
        "elapsed_time": 325,
        "air_time": 300,
        "distance": 2475,
        "wheels_on": 2040,
        "taxi_in": 10,
        "scheduled_arrival": 2100,
        "arrival_time": 2050,
        "arrival_delay": 0,
        "diverted": 0,
        "cancelled": 0,
        "cancellation_reason": None,
        "air_system_delay": None,
        "security_delay": None,
        "airline_delay": None,
        "late_aircraft_delay": None,
        "weather_delay": None,
    }
    row.update(overrides)
    return tuple(row[name] for name, _ in EXPECTED_SOURCE_SCHEMA) + (source_path,)


def _worker_dependency_versions(rows):
    import numpy
    import pyspark as worker_pyspark

    for _ in rows:
        yield worker_pyspark.__version__, numpy.__version__


class MLPredictionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark_scratch = TemporaryDirectory(prefix="flight-delay-prediction-spark-")
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("MLPredictionUnitTests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config(
                "spark.sql.warehouse.dir",
                (Path(cls.spark_scratch.name) / "warehouse").as_uri(),
            )
            .config("spark.local.dir", cls.spark_scratch.name)
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")
        training_curated = transform_flights(
            cls.spark.createDataFrame(
                [
                    flight(arrival_delay=0),
                    flight(arrival_delay=30, month=7, distance=679),
                ],
                schema=SOURCE_SCHEMA,
            )
        )
        prepared = prepare_ml_training_data(training_curated)
        preprocessing = build_feature_pipeline().fit(prepared)
        transformed = preprocessing.transform(prepared)
        classifier = LogisticRegression(
            featuresCol="features", labelCol="is_delayed", maxIter=3
        ).fit(transformed)
        cls.model = PipelineModel(stages=[*preprocessing.stages, classifier])
        cls.manifest = build_manifest(_normalize())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.spark_scratch.cleanup()

    def test_spark_and_numpy_versions_match_in_driver_and_local_workers(self):
        self.assertEqual(pyspark.__version__, "4.2.1")
        self.assertEqual(np.__version__, "1.26.4")

        worker_versions = self.spark.sparkContext.parallelize([0, 1], 2).mapPartitions(
            _worker_dependency_versions
        ).collect()

        self.assertEqual(worker_versions, [("4.2.1", "1.26.4")] * 2)

    def test_inference_accepts_unlabeled_cancelled_and_diverted_scheduled_rows(self):
        curated = transform_flights(
            self.spark.createDataFrame(
                [
                    flight(cancelled=1, arrival_delay=None, cancellation_reason="A", flight_number=101),
                    flight(diverted=1, arrival_delay=None, month=7, distance=679, flight_number=102),
                    flight(airline=None, arrival_delay=None, flight_number=103),
                ],
                schema=SOURCE_SCHEMA,
            )
        )

        predictions, audit = predict_curated_flights(
            self.model,
            curated,
            self.manifest,
            start_date="2015-06-01",
            end_date="2015-07-31",
            batch_id="fixture-batch",
            model_version="reconstructed_v1_20261125",
        )
        rows = predictions.collect()

        self.assertEqual(predictions.columns, list(PREDICTION_OUTPUT_COLUMNS))
        self.assertEqual(len(rows), 2)
        self.assertTrue(all(row["model_version"] == "reconstructed_v1_20261125" for row in rows))
        self.assertTrue(all(row["predicted_is_delayed"] in (0, 1) for row in rows))
        self.assertTrue(all(0.0 <= row["delay_probability"] <= 1.0 for row in rows))
        self.assertTrue(all(row["threshold"] == 0.45 for row in rows))
        self.assertEqual(
            audit,
            {"input_rows": 3, "valid_rows": 2, "rejected_rows": 1, "prediction_rows": 2},
        )
        for leaked in (
            "arrival_delay",
            "departure_delay",
            "departure_time",
            "arrival_time",
            "is_delayed",
            "source_record_id",
        ):
            if leaked == "source_record_id":
                self.assertIn(leaked, predictions.columns)
            else:
                self.assertNotIn(leaked, predictions.columns)

    def test_prediction_threshold_and_version_are_validated(self):
        with self.assertRaisesRegex(ValueError, "reserved"):
            predict_curated_flights(
                self.model,
                object(),
                self.manifest,
                start_date="2015-11-01",
                end_date="2015-11-30",
                batch_id="fixture-batch",
                model_version="reconstructed_v1_20261125",
            )

    def test_prediction_rejects_null_source_record_ids(self):
        curated = transform_flights(
            self.spark.createDataFrame([flight()], schema=SOURCE_SCHEMA)
        ).withColumn("source_record_id", F.lit(None).cast("string"))
        with self.assertRaisesRegex(ValueError, "must be non-null"):
            predict_curated_flights(
                self.model,
                curated,
                self.manifest,
                start_date="2015-06-01",
                end_date="2015-06-30",
                batch_id="fixture-batch",
                model_version="reconstructed_v1_20261125",
            )

    def test_prediction_rejects_duplicate_source_record_ids(self):
        curated = transform_flights(
            self.spark.createDataFrame(
                [flight(flight_number=123), flight(flight_number=124)],
                schema=SOURCE_SCHEMA,
            )
        ).withColumn("source_record_id", F.lit("same-record-id"))
        with self.assertRaisesRegex(ValueError, "duplicate source_record_id"):
            predict_curated_flights(
                self.model,
                curated,
                self.manifest,
                start_date="2015-06-01",
                end_date="2015-06-30",
                batch_id="fixture-batch",
                model_version="reconstructed_v1_20261125",
            )

    def test_natural_key_collisions_are_preserved_with_distinct_source_ids(self):
        curated = transform_flights(
            self.spark.createDataFrame(
                [flight(flight_number=123), flight(flight_number=123)],
                schema=SOURCE_SCHEMA,
            )
        )
        predictions, audit = predict_curated_flights(
            self.model,
            curated,
            self.manifest,
            start_date="2015-06-01",
            end_date="2015-06-30",
            batch_id="fixture-batch",
            model_version="reconstructed_v1_20261125",
        )
        rows = predictions.select("source_record_id").collect()
        self.assertEqual(audit["prediction_rows"], 2)
        self.assertEqual(len({row["source_record_id"] for row in rows}), 2)

    def test_prediction_fails_closed_without_durable_source_identity(self):
        curated = transform_flights(
            self.spark.createDataFrame([flight()], schema=SOURCE_SCHEMA)
        ).drop("source_record_id")
        with self.assertRaisesRegex(ValueError, "stable source_record_id"):
            predict_curated_flights(
                self.model,
                curated,
                self.manifest,
                start_date="2015-06-01",
                end_date="2015-06-30",
                batch_id="fixture-batch",
                model_version="reconstructed_v1_20261125",
            )


if __name__ == "__main__":
    unittest.main()
