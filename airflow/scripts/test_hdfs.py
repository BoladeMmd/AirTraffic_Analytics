from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("AirFlowAnalytics-HDFS-Test")
    .getOrCreate()
)

try:
    sc = spark.sparkContext
    conf = sc._jsc.hadoopConfiguration()

    conf.set("fs.defaultFS", "hdfs://namenode:9000")

    Path = sc._jvm.org.apache.hadoop.fs.Path
    FileSystem = sc._jvm.org.apache.hadoop.fs.FileSystem

    fs = FileSystem.get(conf)

    print("\n===== TEST CONNEXION HDFS =====")
    print("HDFS accessible :", fs.exists(Path("/")))
    print("Contenu de la racine HDFS :")

    for item in fs.listStatus(Path("/")):
        print(item.getPath().toString())

    print("\nConnexion HDFS réussie !")

finally:
    spark.stop()
