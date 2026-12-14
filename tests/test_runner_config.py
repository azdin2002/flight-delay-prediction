"""Static checks of the runner's Spark client configuration."""

from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parent.parent
RUNNER = (ROOT / "scripts" / "run_pipeline.sh").read_text(encoding="utf-8")
HDFS_SITE = (ROOT / "docker" / "spark" / "conf" / "hdfs-site.xml").read_text(encoding="utf-8")
SPARK_DEFAULTS = (ROOT / "docker" / "spark" / "conf" / "spark-defaults.conf").read_text(
    encoding="utf-8"
)


class RunnerSparkConfigTests(unittest.TestCase):
    def test_hdfs_replication_is_one_in_mounted_config(self):
        self.assertIn("<name>dfs.replication</name>", HDFS_SITE)
        self.assertIn("spark.hadoop.dfs.replication  1", SPARK_DEFAULTS)

    def test_ephemeral_client_mounts_the_same_config_as_the_master(self):
        self.assertIn(
            "-v \"$ROOT/docker/spark/conf/spark-defaults.conf:/opt/spark/conf/spark-defaults.conf:ro\"",
            RUNNER,
        )
        self.assertIn(
            "-v \"$ROOT/docker/spark/conf/hdfs-site.xml:/opt/spark/conf/hdfs-site.xml:ro\"",
            RUNNER,
        )

    def test_ephemeral_client_still_uses_the_persistent_ivy_volume(self):
        self.assertIn(
            "-v flight_prediction_spark_ivy:/opt/spark/.home/.ivy2.5.2",
            RUNNER,
        )

    def test_image_check_runs_in_every_mode_except_dry_run(self):
        self.assertIn('if (( ! DRY )); then', RUNNER)
        self.assertIn('python3 "$ROOT/scripts/check_images.py"', RUNNER)
        self.assertLess(
            RUNNER.index('if (( ! DRY )); then'),
            RUNNER.index('engine_gate'),
        )


if __name__ == "__main__":
    unittest.main()
