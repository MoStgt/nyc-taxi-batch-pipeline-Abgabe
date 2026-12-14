import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

jahr = int(sys.argv[1])
monat = int(sys.argv[2])

URL = os.environ["POSTGRES_URL"]
USER = os.environ["POSTGRES_USER"]
PASSWORD = os.environ["POSTGRES_PASSWORD"]
TABELLE = "features.zone_hour"

spark = SparkSession.builder.appName(f"load_postgres_{jahr}_{monat:02d}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

gold = (
    spark.read.parquet("s3a://gold/zone_hour/")
    .filter((F.col("year") == jahr) & (F.col("month") == monat))
)

def loesche_monat():
    jvm = spark._jvm
    conn = jvm.java.sql.DriverManager.getConnection(URL, USER, PASSWORD)
    try:
        stmt = conn.prepareStatement(f"DELETE FROM {TABELLE} WHERE year = ? AND month = ?")      # DELETE ... WHERE year = ? AND month = ?
        stmt.setInt(1, jahr)
        stmt.setInt(2, monat)
        return stmt.executeUpdate()            # Anzahl gelöschter Zeilen
    finally:
        conn.close()

geloescht = loesche_monat()


(gold.write
     .mode("append")
     .jdbc(URL, TABELLE, properties={
         "user": USER,
         "password": PASSWORD,
         "driver": "org.postgresql.Driver",
     }))

print(f"gelöscht:    {geloescht}")
print(f"geschrieben: {gold.count()}")

spark.stop()