


from pyspark.sql import SparkSession
from pyspark.sql import functions as F



# ==========================================
# 1. CONFIGURATION
# ==========================================

INPUT_PATH = "hdfs://namenode:9000/airflow-analytics/bronze/flights"

OUTPUT_PATH = "hdfs://namenode:9000/airflow-analytics/silver/flights"

EXTREME_DELAY_THRESHOLD = 1440


# ==========================================
# 2. INITIALISATION SPARK
# ==========================================

def create_spark_session():

    return (
        SparkSession.builder
        .appName("AirFlowAnalytics-CleanFlights")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.executor.heartbeatInterval", "60s")
        .config("spark.network.timeout", "600s")
        .getOrCreate()
    )

# ==========================================
# 3. LECTURE DES DONNEES
# ==========================================

def load_data(spark):

    print("Lecture du fichier Parquet...")

    df = spark.read.parquet(INPUT_PATH)

    print("Schéma des données :")
    df.printSchema()

    return df


# ==========================================
# 4. TRANSFORMATIONS
# ==========================================


def clean_data(df):

    print("Début des transformations et contrôles qualité...")

    # 1. Détection des retards d'arrivée extrêmes
    df = df.withColumn(
        "extreme_delay_flag",
        F.when(F.col("arr_delay") > EXTREME_DELAY_THRESHOLD, 1)
        .otherwise(0)
    )

    # 2. Détection des retards d'arrivée manquants
    # pour les vols ni annulés ni déroutés
    df = df.withColumn(
        "unexpected_missing_arr_delay_flag",
        F.when(
            (F.col("cancelled") == 0)
            & (F.col("diverted") == 0)
            & F.col("arr_delay").isNull(),
            1
        ).otherwise(0)
    )

    # 3. Détection des dates de vol invalides
    df = df.withColumn(
        "invalid_flight_date_flag",
        F.when(
            F.to_date("flight_date", "yyyy-MM-dd").isNull(),
            1
        ).otherwise(0)
    )

    # 4. Détection des distances nulles ou négatives
    df = df.withColumn(
        "invalid_distance_flag",
        F.when(
            F.col("distance").isNull() | (F.col("distance") <= 0),
            1
        ).otherwise(0)
    )

    # 5. Détection des durées de vol incohérentes
    df = df.withColumn(
        "invalid_air_time_flag",
        F.when(
            F.col("air_time").isNotNull() & (F.col("air_time") <= 0),
            1
        ).otherwise(0)
    )

    # 6. Statut général de qualité
    df = df.withColumn(
        "data_quality_status",
        F.when(
            (F.col("unexpected_missing_arr_delay_flag") == 1)
            | (F.col("invalid_flight_date_flag") == 1)
            | (F.col("invalid_distance_flag") == 1)
            | (F.col("invalid_air_time_flag") == 1),
            "REVIEW"
        ).otherwise("OK")
    )

    return df


# ==========================================
# 5. STATISTIQUES DE QUALITE
# ==========================================


def quality_report(df):

    print("\n===== RAPPORT DE QUALITE DES DONNEES =====")

    report = df.agg(
        F.count("*").alias("total_flights"),

        F.sum("cancelled").alias("cancelled_flights"),

        F.sum("diverted").alias("diverted_flights"),

        F.sum("extreme_delay_flag").alias("extreme_delays"),

        F.sum("unexpected_missing_arr_delay_flag").alias(
            "unexpected_missing_arr_delay"
        ),

        F.sum("invalid_flight_date_flag").alias(
            "invalid_flight_dates"
        ),

        F.sum("invalid_distance_flag").alias(
            "invalid_distances"
        ),

        F.sum("invalid_air_time_flag").alias(
            "invalid_air_times"
        ),

        F.sum(
            F.when(F.col("data_quality_status") == "OK", 1).otherwise(0)
        ).alias("flights_quality_ok"),

        F.sum(
            F.when(F.col("data_quality_status") == "REVIEW", 1).otherwise(0)
        ).alias("flights_quality_review"),

        F.round(F.avg("arr_delay"), 2).alias("average_arr_delay")
    )

    report.show(truncate=False)



# ==========================================
# 6. EXPORT SILVER
# ==========================================

def save_data(df):

    print("Enregistrement dans la couche Silver...")

    (
        df.write
        .mode("overwrite")
        .parquet(OUTPUT_PATH)
    )

    print(f"Données enregistrées : {OUTPUT_PATH}")


# ==========================================
# 7. EXECUTION PRINCIPALE
# ==========================================

def main():

    spark = create_spark_session()

    spark.sparkContext.setLogLevel("WARN")

    try:

        df = load_data(spark)

        df_clean = clean_data(df)

        quality_report(df_clean)

        save_data(df_clean)

        print("Pipeline PySpark terminé avec succès !")

    except Exception as e:

        print(f"Erreur dans le pipeline : {e}")
        raise

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
