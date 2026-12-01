from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SILVER_PATH = "hdfs://namenode:9000/airflow-analytics/silver/flights"
GOLD_PATH = "hdfs://namenode:9000/airflow-analytics/gold"

spark = (
    SparkSession.builder
    .appName("AirFlowAnalytics-ValidateGold")
    .getOrCreate()
)

try:
    print("\n=== VALIDATION DES TABLES GOLD ===")

    silver = spark.read.parquet(SILVER_PATH)

    reference = silver.agg(
        F.count("*").alias("total_flights"),
        F.sum(
            F.when(F.col("cancelled") == 1, 1).otherwise(0)
        ).alias("cancelled_flights")
    ).first()

    expected_total = int(reference["total_flights"])
    expected_cancelled = int(reference["cancelled_flights"])

    print(f"Référence Silver : {expected_total:,} vols")
    print(f"Vols annulés : {expected_cancelled:,}")

    # Tables devant conserver le volume global des vols
    for table in ["flight_performance", "route_analysis", "daily_kpis"]:
        df = spark.read.parquet(f"{GOLD_PATH}/{table}")

        result = df.agg(
            F.sum("total_flights").alias("total_flights"),
            F.sum("cancelled_flights").alias("cancelled_flights")
        ).first()

        total = int(result["total_flights"])
        cancelled = int(result["cancelled_flights"])

        assert total == expected_total, f"{table}: total incorrect"
        assert cancelled == expected_cancelled, f"{table}: annulations incorrectes"

        print(f"[OK] {table}")

    # Vérification des départs et des arrivées
    airport = spark.read.parquet(f"{GOLD_PATH}/airport_traffic")

    movements = airport.groupBy("movement_type").agg(
        F.sum("total_flights").alias("total_flights"),
        F.sum("cancelled_flights").alias("cancelled_flights")
    ).collect()

    movement_types = set()

    for row in movements:
        movement = row["movement_type"]
        movement_types.add(movement)

        assert int(row["total_flights"]) == expected_total, (
            f"{movement}: total incorrect"
        )
        assert int(row["cancelled_flights"]) == expected_cancelled, (
            f"{movement}: annulations incorrectes"
        )

        print(f"[OK] airport_traffic - {movement}")

    assert movement_types == {"DEPARTURE", "ARRIVAL"}, (
        "Types de mouvements incomplets"
    )

    # Vérification de la présence de données dans delay_analysis
    delay = spark.read.parquet(f"{GOLD_PATH}/delay_analysis")

    assert delay.limit(1).count() > 0, "delay_analysis est vide"

    print("[OK] delay_analysis")
    print("\nVALIDATION GOLD TERMINÉE AVEC SUCCÈS.")

finally:
    spark.stop()
