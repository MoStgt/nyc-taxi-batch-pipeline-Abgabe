# NYC-Taxi-Batch-Pipeline

Batch-Pipeline, die die monatlichen Fahrtdaten der NYC Taxi & Limousine Commission (TLC, Yellow Taxi)
herunterlädt, bereinigt, zu Nachfrage-Features je Abholzone und Stunde verdichtet und per SQL bereitstellt.
Das Ergebnis ist die Tabelle `features.zone_hour` in PostgreSQL, z. B. als Trainingsgrundlage für ein Modell zur
Nachfrageprognose.

Alle Komponenten laufen lokal mit Docker Compose. Ein Monat wird mit einem einzigen Airflow-Lauf vollständig verarbeitet.

## Architektur

```
                 ┌──────────────────────── Airflow (Orchestrierung) ─────────────────────────┐
                 │ DAG taxi_pipeline(jahr, monat)                                            │
                 │ ingest ─► clean_trips ─► build_features ─► load_postgres ─► pruefe_abstimmung
                 └───┬────────────┬───────────────┬─────────────────┬──────────────┬────────┘
                     │ python     │ spark-submit  │ spark-submit    │ spark-submit │ spark-submit
                     ▼            ▼               ▼                 ▼              ▼
NYC TLC (HTTPS) ─► bronze ──► silver ───────► gold ─────────► PostgreSQL     Abstimmung
                     │   └──► quarantine                       features.        über alle
                     │                                         zone_hour        Stufen
                     └──── SeaweedFS (S3-kompatibler Data Lake) ────┘
                           Verarbeitung: Spark-Cluster (Master + Worker)
```

| Service | Aufgabe | UI / Port (nur `127.0.0.1`) |
|---|---|---|
| `seaweedfs` | Data Lake mit S3-API, Buckets `bronze`, `silver`, `gold`, `quarantine` | S3: 8333, Master-UI: http://localhost:9333 |
| `spark-master` | Ressourcenverwaltung des Spark-Clusters | http://localhost:8081 |
| `spark-worker` | führt die Spark-Executors aus (2 Cores, 2 GB) | – |
| `postgres` | Serving-Datenbank (`taxi`, Schema `features`) | 5432 |
| `airflow` | Orchestrierung (`airflow standalone`), Spark-Driver im Client-Modus | http://localhost:8080 |
| `ingestion` | legt beim Start die Buckets an und beendet sich; auch für manuelles Laden (`docker compose run --rm ingestion python ingest.py 2024 1`) | – |

### Datenzonen

| Zone | Pfad | Inhalt |
|---|---|---|
| bronze | `s3a://bronze/yellow/year=YYYY/month=MM/` | Originaldateien der TLC, unverändert |
| silver | `s3a://silver/yellow/year=YYYY/month=M/` | gültige Fahrten |
| quarantine | `s3a://quarantine/yellow/year=YYYY/month=M/` | aussortierte Fahrten mit Spalte `grund` |
| gold | `s3a://gold/zone_hour/year=YYYY/month=M/` | Features je Abholzone × Stunde |
| serving | PostgreSQL `features.zone_hour` | Kopie von gold für SQL-Abfragen |

### Bereinigungsregeln

Eine Fahrt kommt in die Quarantäne, wenn sie keine echte Fahrt ist oder eine für die Features benötigte Spalte
(Abholzeit, Abholzone) fehlerhaft ist. Die erste zutreffende Regel bestimmt den `grund`
(definiert in `services/spark/jobs/regeln.py`):

| # | Regel | grund |
|---|---|---|
| 1 | `fare_amount < 0` | `stornobuchung` |
| 2 | Ankunft ≤ Abholung | `zeit_ungueltig` |
| 3 | Abholung liegt nicht im Monat der Datei | `falscher_monat` |
| 4 | `trip_distance > 100` Meilen | `strecke_unplausibel` |
| 5 | Abholzone 264 („Unknown“) oder 265 („Outside of NYC“) | `zone_unbekannt` |

## Voraussetzungen

- Docker Desktop (getestet unter macOS) mit **mindestens 6 GB RAM** für Docker
  (Einstellungen → Resources; während eines Laufs werden ca. 4–5 GB belegt)
- ca. 8 GB freier Speicherplatz (Images ca. 6 GB, Daten ca. 0,5 GB pro Quartal)
- Internetzugang (Download der TLC-Dateien und der Images)

## Schnellstart

Alle Befehle im Ordner `manual/` ausführen.

**1. Alles bauen und starten**
```bash
docker compose up -d --build --wait
```
Der erste Build dauert einige Minuten. Compose startet die Dienste in der richtigen Reihenfolge:
SeaweedFS und Postgres bis zum bestandenen Healthcheck, danach legt der Container `ingestion` die vier Buckets an
(wiederholbar, bestehende Buckets werden erkannt) und beendet sich; erst dann startet Airflow.
Der DAG `taxi_pipeline` ist ab dem ersten Start eingeschaltet. Durch `--wait` kehrt der Befehl erst zurück, wenn
Airflow bereit ist und den DAG geladen hat (Healthcheck); danach kann sofort ein Monat verarbeitet werden.

**2. Einen Monat verarbeiten**
```bash
docker compose exec airflow airflow dags trigger taxi_pipeline -c '{"jahr": 2024, "monat": 1}'
```
Alternativ in der Airflow-UI (http://localhost:8080): `taxi_pipeline` → ▶ Trigger → `jahr` und `monat` eintragen.
Ein Lauf dauert ca. 2–3 Minuten. Es läuft immer nur ein Lauf gleichzeitig (`max_active_runs=1`);
weitere Monate können direkt nacheinander angestoßen werden und warten dann.

## Ergebnis prüfen

**Status des Laufs**
```bash
docker compose exec airflow airflow dags list-runs taxi_pipeline
```
Erwartet: `success`. In der Grid-Ansicht der UI sind alle fünf Tasks grün.

**Abstimmung**: Der letzte Task `pruefe_abstimmung` vergleicht die Zahlen aller Stufen und schlägt fehl,
sobald eine Prüfung nicht stimmt. Sein Log (UI → Lauf → `pruefe_abstimmung` → Logs) zeigt z. B. für Januar 2024:
```
OK     bronze = silver + quarantine     2964624 = 2914543 + 50081
OK     gold-Summe = silver              2914543 = 2914543
OK     postgres = gold (Zeilen)         76152 = 76152
OK     postgres = gold (Summe)          2914543 = 2914543
OK     quarantine-Quote <= 5 %          1.69%
```
Die Prüfung lässt sich auch direkt starten:
```bash
docker compose exec airflow spark-submit /opt/spark-jobs/pruefe_abstimmung.py 2024 1
```

**Daten in PostgreSQL**
```bash
docker compose exec postgres psql -U taxi -d taxi -c \
  "SELECT year, month, count(*), sum(trip_count) FROM features.zone_hour GROUP BY year, month ORDER BY 1, 2;"
```

Beispielabfrage: Wann ist werktags in Midtown (Zone 161) am meisten los?
```bash
docker compose exec postgres psql -U taxi -d taxi -c \
  "SELECT stunde, round(avg(trip_count), 1) AS fahrten FROM features.zone_hour
   WHERE zone_id = 161 AND wochentag BETWEEN 2 AND 6 GROUP BY stunde ORDER BY fahrten DESC LIMIT 5;"
```

## Tests

Unit-Tests der Bereinigungsregeln (11 Fälle inkl. Grenzfälle und Regelreihenfolge), ausgeführt mit lokalem Spark im
Airflow-Container:
```bash
docker compose exec -e PYTHONDONTWRITEBYTECODE=1 airflow \
  python -m pytest -v -p no:cacheprovider /opt/spark-jobs/tests
```
Erwartet: `11 passed`.

## Ergebnisse (Testlauf 1. Quartal 2024)

| Monat | bronze | silver | quarantine | Quote | gold / Postgres (Zeilen) |
|---|---|---|---|---|---|
| Januar | 2.964.624 | 2.914.543 | 50.081 | 1,69 % | 76.152 |
| Februar | 3.007.526 | 2.955.114 | 52.412 | 1,74 % | 73.108 |
| März | 3.582.628 | 3.509.674 | 72.954 | 2,04 % | 87.524 |

Für alle drei Monate gilt: bronze = silver + quarantine und Summe `trip_count` in gold = Postgres = silver.
Mehrfache Läufe desselben Monats liefern identische Ergebnisse (idempotent).

## Projektstruktur

```
manual/
├── docker-compose.yml              alle Dienste, Volumes, Ports
├── .env                            Zugangsdaten (lokale Demo-Werte, siehe Konfiguration)
├── README.md
├── abgabe/                         Abgabe Phase 2: Erläuterung zur Umsetzung
├── docs/
│   ├── ZUSAMMENFASSUNG.md          Architektur und alle Entscheidungen mit Begründung
│   └── zusammenfassung.ipynb       dieselbe Zusammenfassung als Notebook
├── analyse/
│   └── erkunden.py                 explorative Datenanalyse (pandas), Grundlage der Regeln
├── data/source/                    heruntergeladene TLC-Dateien (Bind Mount, nicht im Repository)
└── services/
    ├── ingestion/
    │   ├── Dockerfile
    │   ├── requirements.txt
    │   ├── create_buckets.py       legt bronze/silver/gold/quarantine an (idempotent)
    │   └── ingest.py               Download + Upload nach bronze (python ingest.py JAHR MONAT)
    ├── spark/
    │   ├── Dockerfile              Spark 4.0.1 + S3A- und PostgreSQL-JDBC-Jars
    │   ├── spark-defaults.conf     S3-Endpoint, Zeitzone UTC (gemeinsam für Spark und Airflow)
    │   └── jobs/
    │       ├── regeln.py           die fünf Bereinigungsregeln
    │       ├── clean_trips.py      bronze → silver + quarantine
    │       ├── build_features.py   silver → gold (Zone × Stunde)
    │       ├── load_postgres.py    gold → PostgreSQL (DELETE Monat + append)
    │       ├── pruefe_abstimmung.py  Abstimmung über alle Stufen
    │       ├── test_lesen.py       Verbindungstest Spark ↔ S3 (aus dem Aufbau)
    │       └── tests/              pytest: conftest.py, test_regeln.py
    ├── airflow/
    │   ├── Dockerfile              Airflow 3.1.3 + Java 17 + pyspark + pytest
    │   ├── spark-driver.conf       Driver-Einstellungen (Master, driver.host)
    │   └── dags/
    │       ├── taxi_pipeline.py    der Pipeline-DAG
    │       ├── hallo.py            Beispiel-DAG (aus dem Aufbau)
    │       └── spark_test.py       Test-DAG Spark aus Airflow (aus dem Aufbau)
    └── postgres/init/
        └── 01_schema.sql           Tabelle features.zone_hour (beim ersten Start angelegt)
```

## Daten und Persistenz

| Befehl | Wirkung |
|---|---|
| `docker compose stop` / `start` | Container anhalten/fortsetzen, alles bleibt erhalten |
| `docker compose down` | Container und Netzwerk entfernen; **Volumes bleiben** (Buckets, Postgres, Airflow-Historie) |
| `docker compose down -v` | ⚠️ entfernt zusätzlich **alle Volumes**, d. h. alle verarbeiteten Daten |

Die heruntergeladenen Originaldateien liegen in `data/source/` auf dem Host und überleben auch `down -v`.

## Konfiguration

Alle Zugangsdaten stehen in der Datei `.env` (`test`/`test` für S3, `taxi`/`taxi` für PostgreSQL);
`docker-compose.yml` liest sie von dort. Airflow läuft lokal ohne Login.

> **Hinweis:** Die `.env` ist **bewusst** im Repository enthalten, damit die Pipeline nach dem Klonen ohne weitere
> Einrichtung sofort läuft. Mir ist bewusst, dass Zugangsdaten in einem echten Betrieb nicht in die
> Versionskontrolle gehören, sondern in einen Secrets-Manager. Vertretbar ist es hier nur, weil alle Ports
> ausschließlich an `127.0.0.1` gebunden sind.
>
> **Für einen eigenen Einsatz bitte die Werte in der `.env` ändern** und die Dienste neu erstellen
> (`docker compose up -d --force-recreate`). Ein neues Postgres-Passwort wird nur bei leerem Datenverzeichnis
> übernommen, also nach `docker compose down -v`. Die `psql`-Befehle oben verwenden die Standardwerte `taxi`/`taxi`.

## Weiterführend

- Architektur, alle Entscheidungen (E1–E30) mit Begründung und bekannte Grenzen: [`docs/ZUSAMMENFASSUNG.md`](docs/ZUSAMMENFASSUNG.md)
- Datenquelle: NYC TLC Trip Record Data, https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
