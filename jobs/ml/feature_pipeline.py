"""Leakage-safe Spark MLlib feature preparation for eligible flights."""

from __future__ import annotations

from pyspark.ml import Pipeline
from pyspark.ml.feature import (
    OneHotEncoder,
    OneHotEncoderModel,
    StandardScaler,
    StringIndexer,
    StringIndexerModel,
    VectorAssembler,
)
from pyspark.sql import DataFrame, functions as F

from jobs.etl.transform_flights import (
    ML_FEATURE_COLUMNS,
    select_ml_training_data,
)


CATEGORICAL_FEATURE_COLUMNS = (
    "airline",
    "origin_airport",
    "destination_airport",
)
NUMERIC_FEATURE_COLUMNS = (
    "month",
    "day",
    "day_of_week",
    "scheduled_hour",
    "scheduled_minute",
    "distance",
)
FEATURES_COLUMN = "features"
NUMERIC_FEATURES_COLUMN = "numeric_features"
SCALED_NUMERIC_FEATURES_COLUMN = "scaled_numeric_features"
INFERENCE_CONTEXT_COLUMNS = (
    "flight_date",
    "scheduled_departure",
    "flight_number",
    "tail_number",
    "source_record_id",
)


def prepare_ml_training_data(curated: DataFrame) -> DataFrame:
    """Filter with the ETL's ML eligibility rule and apply its feature allowlist."""
    return select_ml_training_data(curated)


def prepare_ml_inference_data(curated: DataFrame) -> DataFrame:
    """Select pre-departure predictors for rows with valid ETL predictor fields.

    Historical training eligibility requires a known arrival label and a
    non-diverted flight. At inference time neither fact is available yet, so
    use the ETL's predictor-validity indicator and preserve only schedule
    context needed in the output.
    """
    required = {"is_valid_ml_predictors", "flight_date", "scheduled_departure"}
    missing = sorted(required.difference(curated.columns))
    if missing:
        raise ValueError(f"curated data is missing inference columns: {missing}")
    context = [column for column in INFERENCE_CONTEXT_COLUMNS if column in curated.columns]
    return curated.filter(F.col("is_valid_ml_predictors")).select(
        *ML_FEATURE_COLUMNS, *context
    )


def build_feature_pipeline() -> Pipeline:
    """Build categorical encoders and a vector assembler for the ETL allowlist.

    Indexers retain an invalid bucket so categories first seen during
    validation or inference can be transformed. Only pre-departure predictors
    are assembled; the projected label remains available to downstream
    estimators but is never part of the feature vector.
    """
    index_columns = [f"{column}__index" for column in CATEGORICAL_FEATURE_COLUMNS]
    encoded_columns = [f"{column}__onehot" for column in CATEGORICAL_FEATURE_COLUMNS]

    indexers = [
        StringIndexer(
            inputCol=column,
            outputCol=index_column,
            handleInvalid="keep",
            stringOrderType="frequencyDesc",
        )
        for column, index_column in zip(CATEGORICAL_FEATURE_COLUMNS, index_columns)
    ]
    encoder = OneHotEncoder(
        inputCols=index_columns,
        outputCols=encoded_columns,
        handleInvalid="keep",
        dropLast=False,
    )
    numeric_assembler = VectorAssembler(
        inputCols=list(NUMERIC_FEATURE_COLUMNS),
        outputCol=NUMERIC_FEATURES_COLUMN,
        handleInvalid="error",
    )
    scaler = StandardScaler(
        inputCol=NUMERIC_FEATURES_COLUMN,
        outputCol=SCALED_NUMERIC_FEATURES_COLUMN,
        withMean=False,
        withStd=True,
    )
    assembler = VectorAssembler(
        inputCols=[*encoded_columns, SCALED_NUMERIC_FEATURES_COLUMN],
        outputCol=FEATURES_COLUMN,
        handleInvalid="error",
    )
    return Pipeline(stages=[*indexers, encoder, numeric_assembler, scaler, assembler])


def validate_feature_contract() -> None:
    """Fail fast if the ETL feature allowlist drifts from this pipeline."""
    configured = (*CATEGORICAL_FEATURE_COLUMNS, *NUMERIC_FEATURE_COLUMNS)
    if configured != ML_FEATURE_COLUMNS:
        raise ValueError("ML feature pipeline does not match the ETL allowlist")


def feature_names_from_preprocessor(preprocessing_model) -> list[str]:
    """Map assembled vector positions to categorical and numeric feature names."""
    indexers = {
        stage.getOutputCol(): stage
        for stage in preprocessing_model.stages
        if isinstance(stage, StringIndexerModel)
    }
    encoder = next(
        stage
        for stage in preprocessing_model.stages
        if isinstance(stage, OneHotEncoderModel)
    )
    names = []
    for input_column, category_size in zip(
        encoder.getInputCols(), encoder.categorySizes
    ):
        indexer = indexers[input_column]
        labels = [str(label) for label in indexer.labels]
        vector_size = int(category_size)
        if encoder.getHandleInvalid() == "keep":
            vector_size += 1
        if encoder.getDropLast():
            vector_size -= 1
        if vector_size == len(labels) + 1:
            labels.append("__unseen__")
        if vector_size != len(labels):
            labels = [f"category_index_{index}" for index in range(vector_size)]
        names.extend(f"{input_column}={label}" for label in labels)
    names.extend(NUMERIC_FEATURE_COLUMNS)
    return names


validate_feature_contract()
