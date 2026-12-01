from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("AirFlowAnalytics-HDFS-Write-Test")
    .getOrCreate()
)

try:
    destination = "hdfs://namenode:9000/airflow-analytics/bronze/_test_ecriture_spark"

    df = spark.createDataFrame(
        [("Test écriture HDFS depuis Spark",)],
        ["message"]
    )

    df.write.mode("overwrite").text(destination)

    conf = spark.sparkContext._jsc.hadoopConfiguration()
    conf.set("fs.defaultFS", "hdfs://namenode:9000")

    Path = spark.sparkContext._jvm.org.apache.hadoop.fs.Path
    FileSystem = spark.sparkContext._jvm.org.apache.hadoop.fs.FileSystem

    fs = FileSystem.get(conf)

    print("\n===== TEST ECRITURE HDFS =====")
    print("Fichier créé :", fs.exists(Path(destination)))
    print("Écriture Spark vers HDFS réussie !")

finally:
    spark.stop()
