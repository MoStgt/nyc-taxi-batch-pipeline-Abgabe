import pandas as pd

pd.set_option("display.max_columns", None)
pd.set_option("display.width", 200)

df = pd.read_parquet("data/source/yellow_tripdata_2024-01.parquet")

print("\n=== 1. Größe ===")
print(df.shape)

print("\n=== 2. Datentypen ===")
print(df.dtypes)

print("\n=== 3. Fehlende Werte ===")
print(df.isna().sum())

fehlend = df[df["passenger_count"].isna()]
print("payment_type der Zeilen mit fehlenden Werten:")
print(fehlend["payment_type"].value_counts())

print("\n=== 4. Statistik ===")
print(df.describe().T)

print("\n=== 5. Gezielte Prüfungen ===")
abholung = df["tpep_pickup_datetime"]
ankunft = df["tpep_dropoff_datetime"]

print("a) Fahrpreis negativ:      ", (df["fare_amount"] < 0).sum())
print("b) Strecke = 0:            ", (df["trip_distance"] == 0).sum())
print("c) Passagiere = 0:         ", (df["passenger_count"] == 0).sum())
print("d) Ende <= Beginn:         ", (ankunft <= abholung).sum())
print("e) Beginn nicht Jan. 2024: ", ((abholung.dt.year != 2024) | (abholung.dt.month != 1)).sum())

print("\nNegative Fahrpreise nach payment_type:")
negativ = df[df["fare_amount"] < 0]
print(negativ["payment_type"].value_counts())

print("\nAlle payment_type im Datensatz:")
print(df["payment_type"].value_counts())

print("Strecke > 100 Meilen:", (df["trip_distance"] > 100).sum())
print("RatecodeID = 99:     ", (df["RatecodeID"] == 99).sum())

null_strecke = df[df["trip_distance"] == 0]
print(null_strecke["fare_amount"].describe())

null_passagiere = df[df["passenger_count"] == 0]
print(null_passagiere["fare_amount"].describe())