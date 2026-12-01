
from pyspark.sql import SparkSession

SOURCE = "/opt/airflow/data/raw/flights.parquet"
DESTINATION = "hdfs://namenode:9000/airflow-analytics/bronze/flights"

spark = (
    SparkSession.builder
    .appName("AirFlowAnalytics-Bronze-Ingestion")
    .getOrCreate()
)

try:
    print("===== INGESTION BRONZE =====")

    df = spark.read.parquet(SOURCE)

    print(f"Nombre de lignes : {df.count()}")
    print(f"Nombre de colonnes : {len(df.columns)}")

    (
        df.write
        .mode("overwrite")
        .parquet(DESTINATION)
    )

    print(f"Dataset enregistré dans : {DESTINATION}")
    print("Ingestion Bronze terminée avec succès.")

finally:
    spark.stop()
