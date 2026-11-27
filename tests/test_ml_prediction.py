"""Inference schema and pre-departure eligibility tests."""

import unittest

from pyspark.ml import PipelineModel
from pyspark.ml.classification import LogisticRegression
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from jobs.etl.transform_flights import EXPECTED_SOURCE_SCHEMA, transform_flights
from jobs.ml.feature_pipeline import build_feature_pipeline, prepare_ml_training_data
from jobs.ml.predict_flights import (
    PREDICTION_OUTPUT_COLUMNS,
    predict_curated_flights,
)


SOURCE_SCHEMA = StructType(
    [
        StructField(
            name,
            IntegerType() if data_type == "int" else StringType(),
            nullable=True,
        )
        for name, data_type in EXPECTED_SOURCE_SCHEMA
    ]
)


def flight(**overrides):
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
    return tuple(row[name] for name, _ in EXPECTED_SOURCE_SCHEMA)


class MLPredictionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("MLPredictionUnitTests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.catalogImplementation", "in-memory")
            .config("spark.sql.warehouse.dir", "file:/tmp/flight-delay-unit-test-warehouse")
            .config("spark.sql.shuffle.partitions", "2")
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

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_inference_accepts_unlabeled_cancelled_and_diverted_scheduled_rows(self):
        curated = transform_flights(
            self.spark.createDataFrame(
                [
                    flight(cancelled=1, arrival_delay=None, cancellation_reason="A"),
                    flight(diverted=1, arrival_delay=None, month=7, distance=679),
                    flight(airline=None, arrival_delay=None),
                ],
                schema=SOURCE_SCHEMA,
            )
        )

        predictions = predict_curated_flights(
            self.model,
            curated,
            threshold=0.4,
            model_version="v1_20261124",
        )
        rows = predictions.collect()

        self.assertEqual(predictions.columns, list(PREDICTION_OUTPUT_COLUMNS))
        self.assertEqual(len(rows), 2)
        self.assertTrue(all(row["model_version"] == "v1_20261124" for row in rows))
        self.assertTrue(all(row["predicted_is_delayed"] in (0, 1) for row in rows))
        self.assertTrue(all(0.0 <= row["delay_probability"] <= 1.0 for row in rows))
        for leaked in (
            "arrival_delay",
            "departure_delay",
            "departure_time",
            "arrival_time",
            "is_delayed",
        ):
            self.assertNotIn(leaked, predictions.columns)

    def test_prediction_threshold_and_version_are_validated(self):
        curated = transform_flights(
            self.spark.createDataFrame([flight()], schema=SOURCE_SCHEMA)
        )
        with self.assertRaisesRegex(ValueError, "threshold"):
            predict_curated_flights(self.model, curated, 1.1, "v1")
        with self.assertRaisesRegex(ValueError, "version"):
            predict_curated_flights(self.model, curated, 0.5, "  ")


if __name__ == "__main__":
    unittest.main()
