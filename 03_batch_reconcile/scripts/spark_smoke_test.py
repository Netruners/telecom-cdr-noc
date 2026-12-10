import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    spark = (
        SparkSession.builder
        .appName("CDR-Batch-Smoke-Test")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        print("\n=== RUNTIME INFORMATION ===")

        print("Python Version:", sys.version.split()[0])
        print("Spark Version:", spark.version)
        print("Spark Master:", spark.sparkContext.master)
        print(
            "Shuffle Partitions:",
            spark.conf.get("spark.sql.shuffle.partitions"),
        )

        assert spark.version == "3.5.6"

        print("\n=== TIMEZONE CHECK ===")

        spark_timezone = spark.conf.get(
            "spark.sql.session.timeZone"
        )

        jvm_timezone = (
            spark.sparkContext._jvm
            .java.util.TimeZone.getDefault().getID()
        )

        print("Spark Timezone:", spark_timezone)
        print("JVM Timezone:", jvm_timezone)

        assert spark_timezone == "UTC"
        assert jvm_timezone == "UTC"

        print("\n=== DATAFRAME EXECUTION CHECK ===")

        df = spark.createDataFrame(
            [
                ("COMPLETED", 80),
                ("DROPPED", 20),
                ("FAILED", 5),
            ],
            ["outcome", "call_count"],
        )

        df.show()

        total_calls = (
            df.agg(F.sum("call_count").alias("total"))
            .first()["total"]
        )

        print("Total Calls:", total_calls)

        assert total_calls == 105

        print("\n=== PYTHON WORKER CHECK ===")

        worker_versions = (
            spark.sparkContext
            .parallelize([1, 2], 2)
            .map(lambda _: sys.version.split()[0])
            .collect()
        )

        print("Worker Python Versions:", worker_versions)

        assert all(
            version == sys.version.split()[0]
            for version in worker_versions
        )

        print("\n=== PARQUET READ / WRITE CHECK ===")

        with TemporaryDirectory() as tmp_dir:
            output_path = str(Path(tmp_dir) / "smoke.parquet")

            df.write.mode("error").parquet(output_path)

            restored_df = spark.read.parquet(output_path)

            assert restored_df.count() == 3
            assert restored_df.schema == df.schema
            assert sorted(restored_df.collect()) == sorted(df.collect())

            print("Parquet Write: PASS")
            print("Parquet Read: PASS")

        print("\n=== SPARK SMOKE TEST: PASS ===")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()