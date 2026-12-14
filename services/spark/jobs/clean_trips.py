import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from regeln import grund_spalte

jahr = int(sys.argv[1])
monat = int(sys.argv[2])


spark = (
    SparkSession.builder
    .appName(f"clean_trips_{jahr}_{monat:02d}")
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

df = (
    spark.read.parquet("s3a://bronze/yellow/")
    .filter((F.col("year") == jahr)&(F.col("month") == monat))
)

df = df.withColumn("grund", grund_spalte(jahr, monat))

silver = df.filter(F.col("grund").isNull())
quarantine = df.filter(F.col("grund").isNotNull())

(silver.drop("grund")
 .write.mode("overwrite")
 .partitionBy("year", "month")
 .parquet("s3a://silver/yellow/"))

(quarantine
 .write.mode("overwrite")
 .partitionBy("year", "month")
 .parquet("s3a://quarantine/yellow/"))


print(f"Gesamt: {df.count()}")
print(f"Silver: {silver.count()}")
print(f"Quarantine: {quarantine.count()}")
quarantine.groupBy("grund").count().show()

spark.stop()

