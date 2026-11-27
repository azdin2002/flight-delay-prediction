"""Focused tests for leakage-safe MLlib feature preparation."""

import unittest

from pyspark.ml.feature import (
    OneHotEncoder,
    StandardScaler,
    StringIndexer,
    VectorAssembler,
)
from pyspark.ml.linalg import Vector, VectorUDT
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from jobs.etl.transform_flights import (
    EXPECTED_SOURCE_SCHEMA,
    ML_FEATURE_COLUMNS,
    ML_LABEL_COLUMN,
    transform_flights,
)
from jobs.ml.feature_pipeline import (
    CATEGORICAL_FEATURE_COLUMNS,
    FEATURES_COLUMN,
    NUMERIC_FEATURE_COLUMNS,
    build_feature_pipeline,
    feature_names_from_preprocessor,
    prepare_ml_training_data,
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


class MLFeaturePipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("MLFeaturePipelineUnitTests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.catalogImplementation", "in-memory")
            .config("spark.sql.warehouse.dir", "file:/tmp/flight-delay-unit-test-warehouse")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_preparation_uses_etl_eligibility_and_exact_projection(self):
        curated = transform_flights(
            self.spark.createDataFrame(
                [
                    flight(arrival_delay=16),
                    flight(cancelled=1, arrival_delay=None),
                    flight(diverted=1, arrival_delay=20),
                ],
                schema=SOURCE_SCHEMA,
            )
        )

        prepared = prepare_ml_training_data(curated)

        self.assertEqual(prepared.columns, [*ML_FEATURE_COLUMNS, ML_LABEL_COLUMN])
        self.assertEqual(prepared.count(), 1)
        self.assertEqual(prepared.first()[ML_LABEL_COLUMN], 1)
        self.assertEqual(
            set(prepared.columns),
            {*CATEGORICAL_FEATURE_COLUMNS, *NUMERIC_FEATURE_COLUMNS, ML_LABEL_COLUMN},
        )
        for leaked in (
            "departure_delay",
            "arrival_delay",
            "departure_time",
            "arrival_time",
            "diverted",
            "cancelled",
            "air_system_delay",
            "security_delay",
            "airline_delay",
            "late_aircraft_delay",
            "weather_delay",
        ):
            self.assertNotIn(leaked, prepared.columns)

    def test_fitted_pipeline_indexes_encodes_and_assembles_only_features(self):
        curated = transform_flights(
            self.spark.createDataFrame(
                [
                    flight(arrival_delay=16),
                    flight(
                        airline="WN",
                        origin_airport="SFO",
                        destination_airport="SEA",
                        month=7,
                        arrival_delay=0,
                    ),
                ],
                schema=SOURCE_SCHEMA,
            )
        )
        prepared = prepare_ml_training_data(curated)
        pipeline = build_feature_pipeline()

        self.assertTrue(
            all(
                isinstance(stage, StringIndexer)
                for stage in pipeline.getStages()[:3]
            )
        )
        self.assertIsInstance(pipeline.getStages()[3], OneHotEncoder)
        self.assertIsInstance(pipeline.getStages()[4], VectorAssembler)
        self.assertIsInstance(pipeline.getStages()[5], StandardScaler)
        self.assertIsInstance(pipeline.getStages()[6], VectorAssembler)

        fitted_pipeline = pipeline.fit(prepared)
        transformed = fitted_pipeline.transform(prepared)
        rows = transformed.select(ML_LABEL_COLUMN, FEATURES_COLUMN).collect()
        feature_names = feature_names_from_preprocessor(fitted_pipeline)

        self.assertEqual(len(rows), 2)
        self.assertEqual([row[ML_LABEL_COLUMN] for row in rows], [1, 0])
        self.assertTrue(all(isinstance(row[FEATURES_COLUMN], Vector) for row in rows))
        self.assertEqual(len(feature_names), rows[0][FEATURES_COLUMN].size)
        self.assertTrue(
            all(
                row[FEATURES_COLUMN].size > len(NUMERIC_FEATURE_COLUMNS)
                for row in rows
            )
        )
        self.assertIsInstance(transformed.schema[FEATURES_COLUMN].dataType, VectorUDT)
        self.assertNotIn(ML_LABEL_COLUMN, pipeline.getStages()[-1].getInputCols())

        unseen_category = prepare_ml_training_data(
            transform_flights(
                self.spark.createDataFrame(
                    [
                        flight(
                            airline="ZZ",
                            origin_airport="ZZZ",
                            destination_airport="YYY",
                            arrival_delay=16,
                        )
                    ],
                    schema=SOURCE_SCHEMA,
                )
            )
        )
        unseen_features = fitted_pipeline.transform(unseen_category).first()[
            FEATURES_COLUMN
        ]
        self.assertIsInstance(unseen_features, Vector)
        self.assertGreater(unseen_features.size, len(NUMERIC_FEATURE_COLUMNS))


if __name__ == "__main__":
    unittest.main()
