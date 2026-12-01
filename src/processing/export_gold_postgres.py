from pyspark.sql import SparkSession

GOLD_PATH = "hdfs://namenode:9000/airflow-analytics/gold"

JDBC_URL = "jdbc:postgresql://postgres:5432/airflow_analytics"

TABLES = [
    "flight_performance",
    "airport_traffic",
    "delay_analysis",
    "route_analysis",
    "daily_kpis",
]


def main():
    spark = (
        SparkSession.builder
        .appName("AirFlowAnalytics-ExportGoldPostgreSQL")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.executor.heartbeatInterval", "60s")
        .config("spark.network.timeout", "600s")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        for table in TABLES:
            print(f"\nExport de la table : {table}", flush=True)

            input_path = f"{GOLD_PATH}/{table}"
            df = spark.read.parquet(input_path)

            print("Schéma :", flush=True)
            df.printSchema()

            (
                df.coalesce(2)
                .write
                .format("jdbc")
                .option("url", JDBC_URL)
                .option("dbtable", table)
                .option("user", "airflow")
                .option("password", "airflow")
                .option("driver", "org.postgresql.Driver")
                .option("batchsize", "2000")
                .option("numPartitions", "2")
                .mode("overwrite")
                .save()
            )

            print(f"Export terminé : {table}", flush=True)

        print("\nEXPORT DES CINQ TABLES TERMINÉ.", flush=True)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
