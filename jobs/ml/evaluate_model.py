"""Evaluation metrics and validation-only threshold selection."""

from __future__ import annotations

from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, functions as F

from jobs.ml.model_utils import LABEL_COLUMN


DEFAULT_THRESHOLD_GRID = tuple(i / 100 for i in range(15, 76, 5))


def confusion_metrics_at_threshold(
    predictions: DataFrame,
    threshold: float,
    label_column: str = LABEL_COLUMN,
) -> dict[str, float | int]:
    """Compute classification metrics from probability vectors in one pass."""
    result = threshold_metrics(predictions, (threshold,), label_column)[0]
    return result


def threshold_metrics(
    predictions: DataFrame,
    thresholds: tuple[float, ...] | list[float] = DEFAULT_THRESHOLD_GRID,
    label_column: str = LABEL_COLUMN,
) -> list[dict[str, float | int]]:
    """Compute confusion counts for every supplied probability threshold."""
    if not thresholds:
        raise ValueError("at least one threshold is required")
    if any(not 0.0 <= threshold <= 1.0 for threshold in thresholds):
        raise ValueError("thresholds must be between zero and one")

    scored = predictions.select(
        F.col(label_column).cast("int").alias("_label"),
        vector_to_array("probability")[1].alias("_delay_probability"),
    )
    expressions = []
    for index, threshold in enumerate(thresholds):
        predicted_positive = F.col("_delay_probability") >= F.lit(float(threshold))
        expressions.extend(
            (
                F.sum(
                    F.when(predicted_positive & (F.col("_label") == 1), 1).otherwise(0)
                ).alias(f"tp_{index}"),
                F.sum(
                    F.when(predicted_positive & (F.col("_label") == 0), 1).otherwise(0)
                ).alias(f"fp_{index}"),
                F.sum(
                    F.when(~predicted_positive & (F.col("_label") == 1), 1).otherwise(0)
                ).alias(f"fn_{index}"),
                F.sum(
                    F.when(~predicted_positive & (F.col("_label") == 0), 1).otherwise(0)
                ).alias(f"tn_{index}"),
            )
        )

    row = scored.agg(*expressions).first()
    output = []
    for index, threshold in enumerate(thresholds):
        tp, fp, fn, tn = (int(row[f"{key}_{index}"] or 0) for key in ("tp", "fp", "fn", "tn"))
        total = tp + fp + fn + tn
        precision = tp / (tp + fp) if tp + fp else 0.0
        recall = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        output.append(
            {
                "threshold": float(threshold),
                "accuracy": (tp + tn) / total if total else 0.0,
                "precision": precision,
                "recall": recall,
                "f1": f1,
                "confusion_matrix": {"tn": tn, "fp": fp, "fn": fn, "tp": tp},
                "rows": total,
            }
        )
    return output


def select_f1_threshold(
    metrics: list[dict[str, float | int]],
) -> dict[str, float | int]:
    """Select on validation data by F1, then precision, then recall."""
    if not metrics:
        raise ValueError("threshold metrics are empty")
    return max(
        metrics,
        key=lambda item: (
            float(item["f1"]),
            float(item["precision"]),
            float(item["recall"]),
            -float(item["threshold"]),
        ),
    )


def auc_metrics(predictions: DataFrame, label_column: str = LABEL_COLUMN) -> dict[str, float]:
    """Evaluate ROC-AUC and PR-AUC from MLlib raw prediction vectors."""
    return {
        "roc_auc": float(
            BinaryClassificationEvaluator(
                labelCol=label_column,
                rawPredictionCol="rawPrediction",
                metricName="areaUnderROC",
            ).evaluate(predictions)
        ),
        "pr_auc": float(
            BinaryClassificationEvaluator(
                labelCol=label_column,
                rawPredictionCol="rawPrediction",
                metricName="areaUnderPR",
            ).evaluate(predictions)
        ),
    }


def evaluate_at_threshold(
    predictions: DataFrame,
    threshold: float,
    label_column: str = LABEL_COLUMN,
) -> dict[str, float | int | dict[str, int]]:
    """Return threshold metrics plus ranking metrics for one scored dataset."""
    metrics = confusion_metrics_at_threshold(predictions, threshold, label_column)
    return {**metrics, **auc_metrics(predictions, label_column)}


def majority_baseline_metrics(label_counts: dict[int, int]) -> dict[str, float | int | dict[str, int]]:
    """Metrics for a constant majority classifier (constant scores have no ranking power)."""
    negatives, positives = label_counts.get(0, 0), label_counts.get(1, 0)
    total = negatives + positives
    if not total:
        raise ValueError("baseline evaluation requires labeled rows")
    predicts_positive = positives > negatives
    tp = positives if predicts_positive else 0
    fp = negatives if predicts_positive else 0
    fn = 0 if predicts_positive else positives
    tn = 0 if predicts_positive else negatives
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / positives if positives else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {
        "threshold": 0.5,
        "accuracy": (tp + tn) / total,
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "roc_auc": 0.5,
        "pr_auc": positives / total,
        "confusion_matrix": {"tn": tn, "fp": fp, "fn": fn, "tp": tp},
        "rows": total,
    }
