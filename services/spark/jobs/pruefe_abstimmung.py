import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

jahr = int(sys.argv[1])
monat = int(sys.argv[2])
MAX_QUARANTINE_QUOTE = 0.05

spark = SparkSession.builder.appName(f"pruefe_abstimmung_{jahr}_{monat:02d}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def lies(pfad):
    """Liest einen Datensatz aus dem Lake, nur den geprüften Monat."""
    return spark.read.parquet(pfad).filter((F.col("year") == jahr) & (F.col("month") == monat))


# 1. Zählen im Data Lake
bronze = lies("s3a://bronze/yellow/").count()
silver = lies("s3a://silver/yellow/").count()
quarantine = lies("s3a://quarantine/yellow/").count()
gold = lies("s3a://gold/zone_hour/").agg(
    F.count(F.lit(1)).alias("zeilen"),
    F.sum("trip_count").alias("summe"),
).first()

# 2. Zählen in Postgres
pg = (
    spark.read.format("jdbc")
    .option("url", os.environ["POSTGRES_URL"])
    .option("user", os.environ["POSTGRES_USER"])
    .option("password", os.environ["POSTGRES_PASSWORD"])
    .option("driver", "org.postgresql.Driver")
    .option("query", f"SELECT count(*) AS zeilen, sum(trip_count)::bigint AS summe "
                     f"FROM features.zone_hour WHERE year = {jahr} AND month = {monat}")
    .load()
    .first()
)

# 3. Prüfen
quote = quarantine / bronze if bronze else 1.0
pruefungen = [
    # (Name, Bedingung, Details für die Ausgabe)
    ("bronze = silver + quarantine", bronze == silver + quarantine, f"{bronze} = {silver} + {quarantine}"),
    ("gold-Summe = silver",           gold['summe'] == silver, f"{gold['summe']} = {silver}"),
    ("postgres = gold (Zeilen)",      pg['zeilen'] == gold['zeilen'], f"{pg['zeilen']} = {gold['zeilen']}"),
    ("postgres = gold (Summe)",       pg['summe'] == gold['summe'], f"{pg['summe']} = {gold['summe']}"),
    ("quarantine-Quote <= 5 %",      quote <= MAX_QUARANTINE_QUOTE, f"{quote:.2%}"),
]

for name, ok, detail in pruefungen:
    status = "OK    " if ok else "FEHLER"
    print(f"{status} {name:32} {detail}")

spark.stop()

# 4. Ergebnis an Airflow melden
if not all(ok for _, ok, _ in pruefungen):
    sys.exit(1)