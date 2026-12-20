from pyspark.sql import SparkSession

# spark uygulamasının başlangıç noktası
spark = SparkSession.builder \
    .appName("SparkSmokeTest") \
    .master("local[2]") \
    .getOrCreate()

# gereksiz logları azaltmak icin
spark.sparkContext.setLogLevel("WARN")

# spark sürüm kontrolü
print("Spark version:", spark.version)

# test icin örnek trafik verileri
data = [
    ("J1", 10),
    ("J2", 15),
    ("J3", 20)
]

# verilerin dataframe yapısına dönüştürülmesi
df = spark.createDataFrame(
    data,
    ["junction_id", "vehicle_count"]
)

# dataframe içeriği
df.show()

# spark oturumunu kapat
spark.stop()