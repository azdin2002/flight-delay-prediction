#!/usr/bin/env python3
"""Validate and promote an already staged prediction batch (separate approval)."""

from __future__ import annotations

import argparse
import json
import os

from pyspark.sql import SparkSession

from jobs.ml.prediction_storage import promote_prediction_batch_hdfs


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--staging-path", required=True)
    parser.add_argument("--output-root", required=True)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--model-version", required=True)
    parser.add_argument("--promote-hdfs", action="store_true")
    args = parser.parse_args()
    if not args.promote_hdfs:
        raise PermissionError("prediction batch promotion requires separate explicit approval")
    if os.environ.get("HADOOP_USER_NAME") != "hadoop":
        raise PermissionError("prediction promotion must use HADOOP_USER_NAME=hadoop")
    spark = (
        SparkSession.builder.appName("FlightDelayPredictionBatchPromotion")
        .config("spark.cores.max", "1")
        .config("spark.executorEnv.HADOOP_USER_NAME", "hadoop")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.hive.metastore.jars", "builtin")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        result = promote_prediction_batch_hdfs(
            spark,
            staging_path=args.staging_path,
            output_root=args.output_root,
            batch_id=args.batch_id,
            model_version=args.model_version,
            promote_authorized=args.promote_hdfs,
        )
        print("PREDICTION_PROMOTION_RESULT=" + json.dumps(result, sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
