import re
from urllib.parse import urlsplit

from pyspark.sql import SparkSession


def sanitize_jdbc_url(value: str | None) -> str:
    """Keep only the JDBC subprotocol; redact the full endpoint and parameters."""
    if not value:
        return "<REDACTED>"

    match = re.match(r"\Ajdbc:([A-Za-z][A-Za-z0-9+.-]*):", value.strip())
    if match is None:
        return "<REDACTED>"
    return f"jdbc:{match.group(1).lower()}:<REDACTED>"


def sanitize_metastore_uri(value: str | None) -> str:
    """Display the Thrift host and port without userinfo or query parameters."""
    if not value:
        return "<UNSET>"
    try:
        parsed = urlsplit(value.strip())
        if (
            parsed.scheme.lower() != "thrift"
            or not parsed.hostname
            or parsed.port is None
        ):
            return "<REDACTED>"
        return f"thrift://{parsed.hostname}:{parsed.port}"
    except ValueError:
        return "<REDACTED>"


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("DiagnoseHiveConfiguration")
        .config("spark.sql.catalogImplementation", "hive")
        .config("spark.sql.hive.metastore.version", "4.1.0")
        .config("spark.sql.hive.metastore.jars", "maven")
        .config(
            "spark.sql.warehouse.dir",
            "hdfs://namenode:9000/warehouse/tablespace/managed/hive",
        )
        .enableHiveSupport()
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("\n===== HIVE CONFIGURATION HANDOFF =====")
        hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
        print(
            "Hadoop hive.metastore.uris: "
            f"{sanitize_metastore_uri(hadoop_conf.get('hive.metastore.uris'))}"
        )
        print(
            "Hadoop hive.metastore.warehouse.dir: "
            f"{hadoop_conf.get('hive.metastore.warehouse.dir')}"
        )
        print(
            "Hadoop javax.jdo.option.ConnectionURL: "
            f"{sanitize_jdbc_url(hadoop_conf.get('javax.jdo.option.ConnectionURL'))}"
        )

        print("\n===== ACTIVE SPARK CATALOG =====")
        external_catalog = spark._jsparkSession.sharedState().externalCatalog()
        print(f"External catalog class: {external_catalog.getClass().getName()}")

        print("\n===== VISIBLE DATABASES =====")
        databases = [row[0] for row in spark.sql("SHOW DATABASES").collect()]
        print(databases)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
