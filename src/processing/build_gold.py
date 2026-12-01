from pyspark.sql import SparkSession
from pyspark.sql import functions as F

INPUT_PATH = "hdfs://namenode:9000/airflow-analytics/silver/flights"
GOLD_PATH = "hdfs://namenode:9000/airflow-analytics/gold"

def create_spark_session():
    return (
        SparkSession.builder
        .appName("AirFlowAnalytics-BuildGold")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.executor.heartbeatInterval", "60s")
        .config("spark.network.timeout", "600s")
        .getOrCreate()
    )


def prepare_data(df):
    return (
        df
        .withColumn("flight_date", F.to_date("flight_date"))
        .withColumn("cancelled", F.col("cancelled").cast("int"))
        .withColumn("diverted", F.col("diverted").cast("int"))
        .withColumn("dep_delay", F.col("dep_delay").cast("double"))
        .withColumn("arr_delay", F.col("arr_delay").cast("double"))
        .withColumn("distance", F.col("distance").cast("double"))
        .withColumn("carrier_delay", F.col("carrier_delay").cast("double"))
        .withColumn("weather_delay", F.col("weather_delay").cast("double"))
        .withColumn("nas_delay", F.col("nas_delay").cast("double"))
        .withColumn("security_delay", F.col("security_delay").cast("double"))
        .withColumn("late_aircraft_delay", F.col("late_aircraft_delay").cast("double"))
        .withColumn("year", F.year("flight_date"))
        .withColumn("month", F.month("flight_date"))
    )


def save_gold(df, table_name):
    output_path = f"{GOLD_PATH}/{table_name}"

    (
        df.write
        .mode("overwrite")
        .parquet(output_path)
    )

    print(f"Table Gold enregistrée : {output_path}")


def build_flight_performance(df):
    print("\nConstruction de gold_flight_performance...")

    result = (
        df.groupBy("year", "month", "airline_code", "airline")
        .agg(
            F.count("*").alias("total_flights"),
            F.sum("cancelled").alias("cancelled_flights"),
            F.sum("diverted").alias("diverted_flights"),

            F.sum(
                F.when(
                    (F.col("cancelled") == 0) &
                    (F.col("diverted") == 0), 1
                ).otherwise(0)
            ).alias("completed_flights"),

            F.round(
                F.avg(
                    F.when(
                        (F.col("cancelled") == 0) &
                        (F.col("diverted") == 0),
                        F.col("arr_delay")
                    )
                ), 2
            ).alias("average_arr_delay"),

            F.sum(
                F.when(
                    (F.col("cancelled") == 0) &
                    (F.col("diverted") == 0) &
                    (F.col("arr_delay") > 15), 1
                ).otherwise(0)
            ).alias("delayed_flights"),

            F.sum(
                F.when(
                    (F.col("cancelled") == 0) &
                    (F.col("diverted") == 0) &
                    (F.col("arr_delay").isNotNull()) &
                    (F.col("arr_delay") <= 15), 1
                ).otherwise(0)
            ).alias("on_time_flights")
        )
        .withColumn(
            "on_time_rate",
            F.round(
                F.col("on_time_flights") /
                F.when(
                    (F.col("on_time_flights") + F.col("delayed_flights")) > 0,
                    F.col("on_time_flights") + F.col("delayed_flights")
                ), 4
            )
        )
    )

    save_gold(result, "flight_performance")


def build_airport_traffic(df):
    print("\nConstruction de gold_airport_traffic...")

    departures = (
        df.groupBy(
            "year", "month",
            F.col("origin").alias("airport_code"),
            F.col("origin_city").alias("airport_city"),
            F.col("origin_state").alias("airport_state")
        )
        .agg(
            F.count("*").alias("total_flights"),
            F.sum("cancelled").alias("cancelled_flights"),
            F.round(
            F.avg(F.when(F.col("cancelled") == 0, F.col("dep_delay"))), 2
            ).alias("average_delay"),
            F.sum(
                F.when(
                    (F.col("cancelled") == 0) & (F.col("dep_delay") > 15), 1
                ).otherwise(0)
            ).alias("delayed_flights")
        )
        .withColumn("movement_type", F.lit("DEPARTURE"))
    )

    arrivals = (
        df.groupBy(
            "year", "month",
            F.col("dest").alias("airport_code"),
            F.col("dest_city").alias("airport_city"),
            F.col("dest_state").alias("airport_state")
        )
        .agg(
            F.count("*").alias("total_flights"),
            F.sum("cancelled").alias("cancelled_flights"),
            F.round(
                F.avg(
                    F.when(
                        (F.col("cancelled") == 0) & (F.col("diverted") == 0),
                        F.col("arr_delay")
                    )
                ), 2
            ).alias("average_delay"),

            F.sum(
                F.when(
                    (F.col("cancelled") == 0) &
                    (F.col("diverted") == 0) &
                    (F.col("arr_delay") > 15), 1
                ).otherwise(0)
            ).alias("delayed_flights")
        )
        .withColumn("movement_type", F.lit("ARRIVAL"))
    )

    result = departures.unionByName(arrivals)

    save_gold(result, "airport_traffic")


def build_delay_analysis(df):
    print("\nConstruction de gold_delay_analysis...")

    result = (
        df.groupBy(
            "year", "month", "day_of_week",
            "airline_code", "airline"
        )
        .agg(
            F.count("*").alias("total_flights"),
            F.round(
    F.avg(
        F.when(F.col("cancelled") == 0, F.col("dep_delay"))
    ), 2
).alias("average_dep_delay"),

    F.round(
        F.avg(
            F.when(
                (F.col("cancelled") == 0) & (F.col("diverted") == 0),
                F.col("arr_delay")
            )
        ), 2
    ).alias("average_arr_delay"),

    F.sum(
        F.when(
            (F.col("cancelled") == 0) & (F.col("dep_delay") > 15), 1
        ).otherwise(0)
    ).alias("departure_delays_over_15"),

    F.sum(
        F.when(
            (F.col("cancelled") == 0) &
            (F.col("diverted") == 0) &
            (F.col("arr_delay") > 15), 1
        ).otherwise(0)
    ).alias("arrival_delays_over_15"),
            F.round(F.sum("carrier_delay"), 2).alias("carrier_delay_minutes"),
            F.round(F.sum("weather_delay"), 2).alias("weather_delay_minutes"),
            F.round(F.sum("nas_delay"), 2).alias("nas_delay_minutes"),
            F.round(F.sum("security_delay"), 2).alias("security_delay_minutes"),
            F.round(F.sum("late_aircraft_delay"), 2).alias("late_aircraft_delay_minutes")
        )
    )

    save_gold(result, "delay_analysis")


def build_route_analysis(df):
    print("\nConstruction de gold_route_analysis...")

    result = (
        df.groupBy(
            "year", "month", "origin", "origin_city",
            "dest", "dest_city"
        )
        .agg(
            F.count("*").alias("total_flights"),
            F.sum("cancelled").alias("cancelled_flights"),
            F.sum("diverted").alias("diverted_flights"),
            F.round(F.avg("distance"), 2).alias("average_distance"),
            F.round(
                F.avg(
                    F.when(F.col("cancelled") == 0, F.col("dep_delay"))
                ), 2
            ).alias("average_dep_delay"),

            F.round(
                F.avg(
                    F.when(
                        (F.col("cancelled") == 0) & (F.col("diverted") == 0),
                        F.col("arr_delay")
                    )
                ), 2
            ).alias("average_arr_delay"),

            F.sum(
                F.when(
                    (F.col("cancelled") == 0) &
                    (F.col("diverted") == 0) &
                    (F.col("arr_delay") > 15), 1
                ).otherwise(0)
            ).alias("delayed_arrivals")
        )
    )

    save_gold(result, "route_analysis")


def build_daily_kpis(df):
    print("\nConstruction de gold_daily_kpis...")

    result = (
        df.groupBy("flight_date")
        .agg(
            F.count("*").alias("total_flights"),
            F.sum("cancelled").alias("cancelled_flights"),
            F.sum("diverted").alias("diverted_flights"),

            F.round(
                F.avg(
                    F.when(F.col("cancelled") == 0, F.col("dep_delay"))
                ), 2
            ).alias("average_dep_delay"),

            F.round(
                F.avg(
                    F.when(
                        (F.col("cancelled") == 0) & (F.col("diverted") == 0),
                        F.col("arr_delay")
                    )
                ), 2
            ).alias("average_arr_delay"),

            F.sum(
                F.when(
                    (F.col("cancelled") == 0) &
                    (F.col("diverted") == 0) &
                    (F.col("arr_delay") > 15), 1
                ).otherwise(0)
            ).alias("delayed_flights"),

            F.sum(
                F.when(
                    (F.col("cancelled") == 0) &
                    (F.col("diverted") == 0) &
                    (F.col("arr_delay").isNotNull()) &
                    (F.col("arr_delay") <= 15), 1
                ).otherwise(0)
            ).alias("on_time_flights")
        )
        .withColumn(
            "on_time_rate",
            F.round(
                F.col("on_time_flights") /
                F.when(
                    (F.col("on_time_flights") + F.col("delayed_flights")) > 0,
                    F.col("on_time_flights") + F.col("delayed_flights")
                ), 4
            )
        )
    )

    save_gold(result, "daily_kpis")


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        print("Lecture de la couche Silver...")
        df = spark.read.parquet(INPUT_PATH)

        df = prepare_data(df)

        print("Début de la construction des tables Gold...")

        build_flight_performance(df)
        build_airport_traffic(df)
        build_delay_analysis(df)
        build_route_analysis(df)
        build_daily_kpis(df)

        print("\nToutes les tables Gold ont été construites avec succès.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
