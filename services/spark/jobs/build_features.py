import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

jahr = int(sys.argv[1])
monat = int(sys.argv[2])

spark = (
    SparkSession.builder
    .appName(f"build_features_{jahr}_{monat:02d}")
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

df = (spark.read.parquet("s3a://silver/yellow/")
          .filter((F.col("year") == jahr)&(F.col("month") == monat))
          )

abholung = F.col("tpep_pickup_datetime")
ankunft = F.col("tpep_dropoff_datetime")

df = (
    df.withColumn("pickup_hour", F.date_trunc("hour", abholung))
    .withColumn("dauer_min", (F.unix_timestamp(ankunft) - F.unix_timestamp(abholung)) / 60)
)

gold = (
    df.groupBy(F.col("PULocationID").alias("zone_id"), "pickup_hour","year","month")
    .agg(
        F.count(F.lit(1)).alias("trip_count"),
        F.round(F.avg(F.col("trip_distance")),2).alias("avg_distance"),
        F.round(F.avg("fare_amount"),2).alias("avg_fare"),
        F.round(F.avg("dauer_min"),2).alias("avg_dauer_min"),
    )
    .withColumn("wochentag", F.dayofweek("pickup_hour"))
    .withColumn("stunde", F.hour("pickup_hour"))
)


(gold.write.mode("overwrite")
 .partitionBy("year","month")
 .parquet(f"s3a://gold/zone_hour/")
)

print(f"Fahrten in silver: {df.count()}")
print(f"Zeilen in gold: {gold.count()}")
gold.orderBy(F.desc("trip_count")).show(5)

spark.stop()