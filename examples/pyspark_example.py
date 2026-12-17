# Optional PySpark example for the same open-data access mart.
# The local core uses Python + SQLite; this file shows how the transformation
# would be expressed for a larger Spark workload. It is portfolio example code.

from pathlib import Path


def main() -> None:
    try:
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as F
    except ImportError as exc:
        raise SystemExit("Install pyspark to run this optional example") from exc

    root = Path(__file__).resolve().parents[1]
    spark = SparkSession.builder.appName("open-data-access-mart-example").getOrCreate()
    branches = spark.read.option("header", True).csv(str(root / "data/branches_v2_cdc.csv"))
    mart = (
        branches.filter(F.col("operation") != "delete")
        .groupBy("neighbourhood")
        .agg(
            F.count("*").alias("branches"),
            F.avg("weekly_open_hours").alias("avg_weekly_open_hours"),
        )
    )
    mart.show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
