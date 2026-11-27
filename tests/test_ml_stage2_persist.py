"""Stage 2 artifact table design checks in isolated local Spark."""
import json
import tempfile
import unittest
from datetime import date
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.ml.classification import DecisionTreeClassifier
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from jobs.ml.evaluate_model import evaluate_at_threshold
from jobs.ml.feature_pipeline import build_feature_pipeline
from jobs.ml.model_utils import balanced_class_weights, save_pipeline_local, load_pipeline_model, with_class_weights, write_hdfs_json
from jobs.ml.stage2_persist import KEYS, _keyed_split, _ordered_feature_sample, _table_rows


class Stage2ArtifactTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.warehouse = tempfile.TemporaryDirectory(prefix="flight-delay-stage2-warehouse-")
        cls.spark = (SparkSession.builder.master("local[2]")
                     .appName("Stage2ArtifactLocalTests")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.catalogImplementation", "in-memory")
                     .config("spark.sql.warehouse.dir", cls.warehouse.name)
                     .config("spark.sql.shuffle.partitions", "2")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.warehouse.cleanup()

    def test_metrics_tables_include_selected_model_and_test_baseline(self):
        report = {
            "split_counts": {"validation": {"rows": 50},
                             "test": {"rows": 100, "not_delayed": 80, "delayed": 20}},
            "candidates": [{
                "name": "decision_tree_balanced_d6",
                "parameters": {"maxDepth": 6, "seed": 7},
                "training_rows": 100,
                "validation_roc_auc": 0.6,
                "validation_pr_auc": 0.3,
                "validation_best_threshold": {
                    "threshold": 0.45, "precision": 0.2, "recall": 0.5,
                    "f1": 0.2857142857,
                    "confusion_matrix": {"tn": 30, "fp": 10, "fn": 5, "tp": 5},
                },
            }],
        }
        with tempfile.TemporaryDirectory(prefix="flight-delay-stage2-report-") as directory:
            report_path = Path(directory) / "report.json"
            report_path.write_text(json.dumps(report), encoding="utf-8")
            metrics = {"rows": 100, "roc_auc": 0.58, "pr_auc": 0.22,
                       "precision": 0.2, "recall": 0.5, "f1": 0.2857,
                       "confusion_matrix": {"tn": 70, "fp": 10, "fn": 10, "tp": 10}}
            comparisons, confusions = _table_rows(str(report_path), metrics, {0: 80, 1: 20})
        self.assertEqual(len(comparisons), 3)  # validation model, loaded test model, baseline
        self.assertEqual(len(confusions), 3)
        selected = [row for row in comparisons if row["split"] == "test" and row["is_selected"]]
        self.assertEqual(len(selected), 1)
        baseline = comparisons[-1]
        self.assertEqual(baseline["model"], "baseline_always_not_delayed")
        self.assertEqual(baseline["pr_auc"], 0.2)
        self.assertEqual(confusions[-1], {"split": "test", "model": "baseline_always_not_delayed",
                                         "tn": 80, "fp": 0, "fn": 20, "tp": 0})

    def test_local_runner_path_trains_persists_evaluates_and_writes_all_outputs(self):
        """Exercise the Stage 2 sequence using only local file:// staging."""
        rows = []
        for month, day in ((1, 2), (1, 3), (9, 2), (9, 3), (11, 2), (11, 3)):
            for label, airline in ((0, "AA"), (1, "WN")):
                rows.append((2015, month, day, airline, 100 + label, "JFK", "LAX", 800 + label,
                             True, date(2015, month, day), label, day % 7 + 1, 8 + label,
                             15, 1000 + label * 100.0))
        schema = ("year int, month int, day int, airline string, flight_number int, "
                  "origin_airport string, destination_airport string, scheduled_departure int, "
                  "is_ml_eligible boolean, flight_date date, is_delayed int, day_of_week int, "
                  "scheduled_hour int, scheduled_minute int, distance double")
        curated = self.spark.createDataFrame(rows, schema)
        train = _keyed_split(curated, "train")
        preprocessor = build_feature_pipeline().fit(train)
        prepared = preprocessor.transform(train)
        weighted = with_class_weights(prepared, balanced_class_weights({0: 2, 1: 2}))
        tree = DecisionTreeClassifier(featuresCol="features", labelCol="is_delayed", maxDepth=2,
                                      maxBins=8, minInstancesPerNode=1, impurity="gini", seed=7,
                                      weightCol="class_weight").fit(weighted)
        model = PipelineModel(stages=[*preprocessor.stages, tree])
        with tempfile.TemporaryDirectory(prefix="flight-delay-stage2-e2e-") as directory:
            root = Path(directory)
            model_uri = save_pipeline_local(model, str(root / "model"))
            manifest_uri = (root / "model" / "manifest.json").as_uri()
            write_hdfs_json(self.spark, manifest_uri, {"run_id": "local", "threshold": 0.45}, write_authorized=True)
            loaded = load_pipeline_model(model_uri)
            sample = _ordered_feature_sample(curated, "validation", 10)
            before = model.transform(sample).select(*KEYS, "prediction", "probability").collect()
            after = loaded.transform(sample).select(*KEYS, "prediction", "probability").collect()
            self.assertEqual(before, after)
            scored = loaded.transform(_keyed_split(curated, "test"))
            metrics = evaluate_at_threshold(scored.select("is_delayed", "rawPrediction", "probability"), 0.45)
            predictions = scored.withColumn("probability", vector_to_array("probability")[1]).select(
                *KEYS, F.col("is_delayed").alias("label"), "probability", "prediction")
            outputs = {
                "model_comparison": self.spark.createDataFrame([("tree", metrics["f1"] )], "model string, f1 double"),
                "model_confusion": self.spark.createDataFrame([(metrics["confusion_matrix"]["tn"],)], "tn long"),
                "model_feature_importance": self.spark.createDataFrame([("distance", float(tree.featureImportances.toArray().sum()))], "feature string, importance double"),
                "model_predictions_test": predictions,
                "kpi_model_airline_month": predictions.groupBy("airline", "month").count(),
            }
            for name, frame in outputs.items():
                path = (root / "analytics" / name).as_uri()
                frame.write.mode("errorifexists").parquet(path)
                self.assertGreater(self.spark.read.parquet(path).count(), 0)
            self.assertEqual(json.loads("\n".join(row["value"] for row in self.spark.read.text(manifest_uri).collect()))["run_id"], "local")


if __name__ == "__main__":
    unittest.main()
