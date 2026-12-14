from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("test_lesen").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet("s3a://bronze/yellow/")

df.printSchema()
df.count()
df.groupBy("year", "month").count().show()

spark.stop()