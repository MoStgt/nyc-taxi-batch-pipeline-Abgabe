from pyspark.sql import functions as F

UNBEKANNTE_ZONEN = (264, 265)


def grund_spalte(jahr, monat):
    """Liefert den Grund für die Quarantäne, oder null für gültige Fahrten."""
    abholung = F.col("tpep_pickup_datetime")
    ankunft = F.col("tpep_dropoff_datetime")
    return (
        F.when(F.col("fare_amount") < 0, "stornobuchung")
        .when(ankunft<=abholung, "zeit_ungueltig")
        .when((F.year(abholung) != jahr)|(F.month(abholung) != monat), "falscher_monat")
        .when(F.col("trip_distance") > 100, "strecke_unplausibel")
        .when(F.col("PULocationID").isin(*UNBEKANNTE_ZONEN), "zone_unbekannt")
    )