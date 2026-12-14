
from urllib.request import urlretrieve
import boto3
from pathlib import Path
from urllib.error import HTTPError
import os
import sys

ENDPOINT = os.environ.get("S3_ENDPOINT", "http://localhost:8333")
ACCESS_KEY = os.environ.get("S3_ACCESS_KEY", "test")
SECRET_KEY = os.environ.get("S3_SECRET_KEY", "test")
REGION = os.environ.get("S3_REGION", "us-east-1")


QUELLE = Path(os.environ.get("QUELLE") or Path(__file__).resolve().parents[2] / "data" / "source")
BASIS_URL = os.environ.get("BASIS_URL", "https://d37ci6vzurychx.cloudfront.net/trip-data")
BUCKET = os.environ.get("BUCKET", "bronze")


def download(jahr, monat):
    dateiname = f"yellow_tripdata_{jahr}-{monat:02d}.parquet"
    url = f"{BASIS_URL}/{dateiname}"
    lokal_datei = QUELLE / dateiname
    QUELLE.mkdir(parents=True, exist_ok=True)

    if not lokal_datei.exists():
        print(f"Datei {lokal_datei} wird heruntergeladen")
        try:
            urlretrieve(url, lokal_datei)
        except HTTPError as e:
            if e.code == 403:
                print(f"{url} nicht verfügbar (HTTP 403: noch nicht veröffentlicht oder URL falsch)")
            else:
                print(f"Fehler beim Herunterladen der Datei {url}: {e}")
            raise
        return lokal_datei
    else:
        print(f"Datei {lokal_datei} bereits vorhanden")
        return lokal_datei

def upload(lokal_datei, jahr, monat):
    s3 = s3_client()
    key = f"yellow/year={jahr}/month={monat:02d}/{lokal_datei.name}"
    s3.upload_file(lokal_datei, BUCKET, key)
    return key

def ingest_monat(jahr, monat):
    lokal_datei = download(jahr, monat)
    upload(lokal_datei, jahr, monat)
    print(f"Datei {lokal_datei} wurde hochgeladen")

def s3_client():
    return boto3.client('s3',
                endpoint_url=ENDPOINT,
                aws_access_key_id=ACCESS_KEY,
                aws_secret_access_key=SECRET_KEY,
                region_name=REGION,)

def zeige_bucket():
    s3 = s3_client()
    for obj in s3.list_objects_v2(Bucket=BUCKET).get('Contents', []):
        print(obj['Key'])
        print(round(obj["Size"]/(1024*1024), 1), "MB")
        
if __name__ == "__main__":
    if len(sys.argv) == 3:
        # Ein Monat (Airflow): Fehler NICHT abfangen
        ingest_monat(int(sys.argv[1]), int(sys.argv[2]))
    else:
        # Mehrere Monate (von Hand): dein bisheriger Code mit try/except und continue
        for monat in [1, 2, 3]:
            try:
                ingest_monat(2024, monat)
            except HTTPError as e:
                if e.code == 403:
                    print(f"{monat} übersprungen")
                    continue
                else:
                    print(f"Fehler beim Eintragen der Datei {monat}: {e}")
                    raise
    zeige_bucket()