from datetime import datetime

import pytest

from regeln import grund_spalte

JAHR, MONAT = 2024, 1


def fahrt(**aenderungen):
    """Eine gültige Beispielfahrt; einzelne Felder lassen sich überschreiben."""
    zeile = {
        "tpep_pickup_datetime": datetime(2024, 1, 15, 8, 0),
        "tpep_dropoff_datetime": datetime(2024, 1, 15, 8, 20),
        "fare_amount": 12.5,
        "trip_distance": 2.0,
        "PULocationID": 161,
        "DOLocationID": 236,
    }
    zeile.update(aenderungen)
    return zeile


def grund_fuer(spark, zeile):
    df = spark.createDataFrame([zeile]).withColumn("grund", grund_spalte(JAHR, MONAT))
    return df.first()["grund"]


@pytest.mark.parametrize("aenderungen, erwartet", [
    ({},                                   None),               # gültige Fahrt
    ({"fare_amount": -3.0},                "stornobuchung"),
    ({"tpep_dropoff_datetime": datetime(2024, 1, 15, 7, 59)}, "zeit_ungueltig"),   # Ankunft VOR Abholung
    ({"tpep_dropoff_datetime": datetime(2024, 1, 15, 8, 0)}, "zeit_ungueltig"),   # Ankunft = Abholung (0 Sekunden)
    ({"tpep_pickup_datetime": datetime(2023, 12, 31, 8, 0)}, "falscher_monat"),   # Abholung am 31.12.2023
    ({"trip_distance": 100.1},                                  "strecke_unplausibel"),
    ({"trip_distance": 100.0},                                  None),               # Grenzfall: genau 100 Meilen
    ({"PULocationID": 265},                "zone_unbekannt"),
    ({"PULocationID": 264},                                  "zone_unbekannt"),   # die andere unbekannte Zone
    ({"DOLocationID": 265},                                  None),               # ZIEL 265 ist erlaubt
    ({"fare_amount": -3.0, "tpep_dropoff_datetime": datetime(2024, 1, 15, 8, 0)}, "stornobuchung"),    # Storno UND 0 Sekunden → erste Regel gewinnt
])
def test_grund(spark, aenderungen, erwartet):
    assert grund_fuer(spark, fahrt(**aenderungen)) == erwartet