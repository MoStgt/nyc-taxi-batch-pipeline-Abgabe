# NYC-Taxi-Batch-Pipeline – Architektur und Entscheidungen

Zusammenfassung des Nachbaus in `manual/` (Stand: 14.12.2026, Abgabe Phase 2).
Ziel: Monatliche Fahrtdaten der NYC Taxi & Limousine Commission (TLC) automatisiert laden, bereinigen,
zu ML-Features (Nachfrage je Zone und Stunde) verdichten und per SQL bereitstellen.

---

## 1. Architektur auf einen Blick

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

### Komponenten

| Service | Image / Version | Aufgabe | Port (nur 127.0.0.1) | Persistenz |
|---|---|---|---|---|
| `seaweedfs` | `chrislusf/seaweedfs:4.53` | Data Lake mit S3-API (Buckets bronze/silver/gold/quarantine) | 8333 (S3), 9333 (Master-UI) | Volume `seaweedfs-data` |
| `ingestion` | eigenes Image, `python:3.13-slim` + `boto3==1.44.12` | Buckets anlegen, Monatsdateien laden (manuell) | – | Bind Mount `./data/source` |
| `spark-master` | eigenes Image, `apache/spark:4.0.1-python3` + S3A- und JDBC-Jars | Ressourcenverwaltung des Clusters | 8081 (UI) | keine |
| `spark-worker` | dasselbe Image | führt die Executors aus (2 Cores, 2 GB) | – | keine |
| `postgres` | `postgres:17.6` | Serving-Datenbank für die Features | 5432 | Volume `postgres-data` |
| `airflow` | eigenes Image, `apache/airflow:3.1.3-python3.10` + Java 17 + `pyspark==4.0.1` + `pytest` | Orchestrierung, Spark-Driver (Client-Modus), Testumgebung | 8080 (UI) | Volume `airflow-data` (Metadatenbank, Logs) |

### Datenzonen (Medallion-Architektur)

| Zone | Pfad | Inhalt | Januar 2024 | Februar 2024 |
|---|---|---|---|---|
| bronze | `s3://bronze/yellow/year=YYYY/month=MM/` | Originaldateien der TLC, unverändert | 2.964.624 Fahrten | 3.007.526 |
| silver | `s3://silver/yellow/year=YYYY/month=M/` | gültige Fahrten | 2.914.543 | 2.955.114 |
| quarantine | `s3://quarantine/yellow/year=YYYY/month=M/` | aussortierte Fahrten + Spalte `grund` | 50.081 (1,69 %) | 52.412 (1,74 %) |
| gold | `s3://gold/zone_hour/year=YYYY/month=M/` | Features je Zone × Stunde | 76.152 Zeilen | 73.108 Zeilen |
| serving | PostgreSQL `features.zone_hour` | Kopie von gold für SQL-Abfragen | 76.152 Zeilen | 73.108 Zeilen |

**Abstimmung (Beweis, dass keine Fahrt verloren geht):**
bronze = silver + quarantine und Summe `trip_count` in gold = Postgres = Anzahl Fahrten in silver.
Für beide Monate exakt erfüllt.

---

## 2. Datenfluss Schritt für Schritt

### 2.1 Ingestion (`services/ingestion/ingest.py`)
1. Datei `yellow_tripdata_YYYY-MM.parquet` von der TLC-CDN laden, falls sie lokal noch nicht in `data/source/` liegt.
2. Unverändert nach `bronze/yellow/year=YYYY/month=MM/<dateiname>` hochladen.
3. Aufruf: `python ingest.py 2024 2` (ein Monat, Fehler führen zu Exit-Code 1) oder ohne Parameter (Jan–März, fehlende Monate werden übersprungen).

### 2.2 Bereinigung (`services/spark/jobs/clean_trips.py jahr monat`)
Jede Fahrt wird gegen fünf Regeln geprüft. Die **erste** zutreffende Regel bestimmt den `grund` (`F.when`-Kette).

| # | Regel | grund | Begründung | Jan | Feb |
|---|---|---|---|---|---|
| 1 | `fare_amount < 0` | stornobuchung | Storno-/Korrekturbuchung, keine echte Fahrt | 37.448 | 40.655 |
| 2 | Ankunft ≤ Abholung | zeit_ungueltig | Dauer unmöglich, Abholzeit unzuverlässig | 866 | 802 |
| 3 | Abholung nicht im Monat der Datei | falscher_monat | Zeitstempel fehlerhaft, Fahrt gehört nicht in diese Partition | 17 | 14 |
| 4 | `trip_distance > 100` Meilen | strecke_unplausibel | innerhalb NYC unrealistisch, Datenfehler | 56 | 69 |
| 5 | `PULocationID` ∈ {264, 265} | zone_unbekannt | Abholzone „Unknown“ / „Outside of NYC“, für Zonen-Features unbrauchbar | 11.694 | 10.872 |

**Bewusst behalten:** Strecke = 0 (60.371), Passagiere = 0 (31.465), `payment_type` = 0 mit fehlenden Spalten (140.162),
`RatecodeID` = 99 (28.663), Zielzone 264/265.

**Leitprinzip:** *Gelöscht wird, wenn es keine echte Fahrt ist oder eine benötigte Spalte (Abholzeit, Abholzone) fehlerhaft ist – sonst behalten.*
Die Features brauchen nur Abholzeit und Abholzone; Fehler in anderen Spalten sind kein Grund, eine echte Fahrt zu verwerfen.

### 2.3 Aggregation (`build_features.py jahr monat`)
`groupBy(zone_id, pickup_hour)` mit:
`trip_count`, `avg_distance`, `avg_fare`, `avg_dauer_min` sowie `wochentag` (1 = So … 7 = Sa) und `stunde` (0–23).

### 2.4 Serving (`load_postgres.py jahr monat`)
1. `DELETE FROM features.zone_hour WHERE year = ? AND month = ?` (Prepared Statement über `spark._jvm`).
2. gold-Monat per JDBC `append` schreiben.

Tabelle `features.zone_hour`: Primärschlüssel `(zone_id, pickup_hour)`, `pickup_hour` als `timestamp` ohne Zeitzone.

### 2.5 Orchestrierung (`services/airflow/dags/taxi_pipeline.py`)
- Parameter `jahr` / `monat` über ein Formular beim Trigger (`Param` mit Typ- und Bereichsprüfung).
- Fünf `BashOperator`-Tasks, verkettet mit `>>`; Werte per Jinja-Template `{{ params.jahr }}` zur Laufzeit eingesetzt.
- `retries=2`, `retry_delay=1 min`, `max_active_runs=1`; die Abstimmung ohne Retries, weil ein Zählfehler beim Wiederholen nicht verschwindet.

### 2.6 Abstimmung (`pruefe_abstimmung.py jahr monat`)
Letzter Task des DAG. Zählt den Monat in allen Stufen und schlägt fehl (Exit-Code 1, Task rot), sobald eine Prüfung nicht stimmt:

| Prüfung | Bedeutung |
|---|---|
| bronze = silver + quarantine | Bereinigung verliert und verdoppelt keine Fahrt |
| Summe `trip_count` in gold = silver | Aggregation zählt jede gültige Fahrt genau einmal |
| Postgres = gold (Zeilen und Summe) | Laden ist vollständig, ohne Duplikate |
| quarantine-Quote ≤ 5 % | Warnsignal für Formatänderungen oder fehlerhafte Lieferungen der Quelle |

---

## 3. Entscheidungen mit Begründung

### 3.1 Infrastruktur

**E1 – Docker Compose für die gesamte Pipeline**
Ein `docker compose up` startet alles reproduzierbar auf jedem Rechner; Versionen sind im Code festgehalten (Infrastructure as Code).
Alternative Kubernetes wäre für ein Einzelrechner-Projekt überdimensioniert.

**E2 – Alle Versionen gepinnt** (`seaweedfs:4.53`, `spark:4.0.1`, `postgres:17.6`, `airflow:3.1.3`, `boto3==1.44.12`, Jar-Versionen)
Ohne Pinning kann ein neues Image die Pipeline stillschweigend brechen (Beispiel: Postgres 18 verlegt das Datenverzeichnis).
Reproduzierbarkeit: In einem Jahr entsteht exakt dieselbe Umgebung.

**E3 – Ports nur an `127.0.0.1` gebunden**
Dienste sind nur vom eigenen Rechner erreichbar, nicht aus dem Netzwerk. Das erlaubt einfache lokale Zugangsdaten (`test`/`test`, Airflow ohne Login). Sie stehen in der bewusst versionierten `.env`, damit die Pipeline nach dem Klonen sofort läuft; für einen eigenen Einsatz sind sie dort zu ändern.

**E4 – Benannte Volumes für Zustand, Bind Mounts für Code**
Volumes (`seaweedfs-data`, `postgres-data`, `airflow-data`) überleben `docker compose down` und jedes Neuerstellen eines Containers; nur `down -v` löscht sie. Container bleiben austauschbar („cattle, not pets“).
Code und Konfiguration liegen als Bind Mounts auf dem Mac (`jobs/`, `dags/`, `init/`) – Änderungen wirken ohne Neubau.
Laufzeitdaten von Diensten gehören in benannte Volumes (schnell, Image-Inhalt wird beim ersten Start kopiert), nicht in Bind Mounts.
Spark-Zustand (App-Liste, Temp-Dateien) wird bewusst nicht gesichert – er entsteht bei jedem Lauf neu.

**E5 – Healthchecks + `depends_on: condition: service_healthy`**
„Container läuft“ heißt nicht „Dienst ist bereit“. Die Ingestion wartet, bis SeaweedFS wirklich S3-Anfragen beantwortet
(`wget` auf `127.0.0.1:8333`, nicht `localhost`, weil das auf IPv6 `::1` auflöst). Postgres prüft mit `pg_isready`.
Airflow startet erst, wenn Postgres gesund ist und der Container `ingestion` die Buckets angelegt hat (`service_completed_successfully`); zusammen mit `DAGS_ARE_PAUSED_AT_CREATION=false` genügt so ein einziges `docker compose up -d --build --wait`, um die Pipeline startbereit zu machen. Der Healthcheck von Airflow (API-Endpunkt `/api/v2/monitor/health` und geladener DAG `taxi_pipeline`) sorgt dafür, dass `--wait` erst zurückkehrt, wenn ein Lauf sofort angestoßen werden kann.

**E6 – Konfiguration über Umgebungsvariablen (12-Factor)**
Endpoint, Zugangsdaten und Pfade kommen aus der Umgebung; derselbe Code läuft auf dem Mac und im Container.
Pflichtwerte (Postgres-Passwort) mit `os.environ[...]` → fail fast; sinnvolle Standardwerte (lokaler Endpoint) mit `.get(...)`.

### 3.2 Speicherung

**E7 – SeaweedFS als S3-kompatibler Object Store statt lokaler Ordner**
Die S3-API ist der Industriestandard für Data Lakes. Code (boto3, Spark S3A) funktioniert unverändert auch mit AWS S3 –
nur der Endpoint in der Konfiguration ändert sich. SeaweedFS ist leichtgewichtig und lizenzrechtlich unproblematisch.

**E8 – Medallion-Architektur (bronze / silver / gold) + quarantine**
- **bronze** bewahrt die Originale: Jede spätere Stufe lässt sich jederzeit neu berechnen (Reproduzierbarkeit, Nachvollziehbarkeit).
- **silver** trennt Datenqualität von Fachlogik.
- **gold** enthält nur das fertige Produkt für Konsumenten.
- **quarantine** statt Löschen: Aussortierte Zeilen bleiben mit Grund erhalten → Regeln sind überprüfbar und Fehlentscheidungen korrigierbar.

**E9 – Hive-Partitionierung `year=…/month=…` und Parquet**
Partition Pruning: Ein Job für Februar liest nur den Februar-Ordner. Partitionen sind die Einheit für Idempotenz (ein Monat = eine Partition).
Parquet ist spaltenorientiert, komprimiert und speichert das Schema mit.

**E10 – Präfix = Datensatzname** (`yellow/`, `zone_hour/`)
Mehrere Datensätze können im selben Bucket nebeneinander liegen (später z. B. `green/`, `fhv/`).
Gold heißt `zone_hour`, weil es keine Fahrten mehr enthält, sondern einen neuen Datensatz.

### 3.3 Verarbeitung

**E11 – Spark statt pandas**
Ein Monat hat ca. 3 Mio. Zeilen; ein Jahr bzw. mehrere Jahre passen nicht mehr bequem in den Arbeitsspeicher eines Prozesses.
Spark verteilt die Arbeit auf Executors und skaliert durch weitere Worker, ohne den Code zu ändern.
pandas wurde nur für die explorative Analyse (EDA) eines Monats genutzt.

**E12 – Spark Standalone-Cluster (Master + Worker) in Docker**
Zeigt das Prinzip Driver / Cluster-Manager / Executor realistisch, bleibt aber ohne YARN oder Kubernetes einfach.
Worker auf 2 Cores / 2 GB begrenzt, damit alles in 7,6 GB Docker-RAM passt.

**E13 – S3A mit exakt passenden Jars** (`hadoop-aws 3.4.1` + AWS SDK Bundle `2.24.6`)
Spark 4.0.1 enthält Hadoop 3.4.1; abweichende Versionen führen zu `ClassNotFoundException`/`NoSuchMethodError`.
Einstellungen zentral in `spark-defaults.conf` (Endpoint, Path-Style, kein SSL, Zeitzone UTC).

**E14 – Bereinigungsregeln datengetrieben aus einer EDA abgeleitet**
Jede Regel ist mit Zahlen begründet (Kapitel 2.2). Am Februar validiert: fast identische Verteilung (1,69 % vs. 1,74 %) → Regeln sind allgemein, nicht auf den Januar zugeschnitten.

**E15 – Ein `grund` pro Zeile, Reihenfolge bewusst gewählt**
`F.when` liefert die erste zutreffende Regel. Storno steht oben, weil es der grundlegendste Fehler ist (gar keine Fahrt).
Die Reihenfolge ändert nur die Verteilung der Gründe, nicht welche Zeilen aussortiert werden.

**E16 – Abholzone 264/265 bereits in silver aussortiert, Zielzone nicht**
Konsistent mit dem Leitprinzip: Die Abholzone ist eine benötigte Spalte. Eine Fahrt *nach* außerhalb NYC (z. B. Newark) ist dagegen echt.

**E17 – Zeitstempel ohne Zeitzone, Spark-Sitzung in UTC**
TLC-Zeiten sind New Yorker Ortszeit ohne Zeitzonenangabe. UTC als Sitzungszeitzone und `timestamp` (nicht `timestamptz`) in Postgres
verhindern jede ungewollte Umrechnung: 18 Uhr bleibt 18 Uhr.

**E18 – Features je Zone × Stunde mit Wochentag und Stunde als eigene Spalten**
Nachfrageprognose braucht die Zielgröße (`trip_count`) auf einer festen Raster-Ebene; Wochentag/Stunde sind die stärksten saisonalen Merkmale
(Beispiel Midtown, Zone 161, werktags: Spitze 18 Uhr mit Ø 511 Fahrten).

### 3.4 Serving

**E19 – PostgreSQL zusätzlich zum Data Lake**
Lake = Lager (große Mengen, Batch); Datenbank = Verkaufstheke (schnelle SQL-Abfragen in Millisekunden, erzwungene Typen und Schlüssel).
Nur gold wird bereitgestellt – klein (ca. 75.000 Zeilen/Monat) und fertig für Konsumenten.

**E20 – Schema per Init-Skript, Primärschlüssel `(zone_id, pickup_hour)`**
`docker-entrypoint-initdb.d` legt die Tabelle beim ersten Start automatisch an (nur bei leerem Datenverzeichnis).
Der Primärschlüssel ist minimal und macht Doppelschreiben zu einem lauten Fehler statt zu stillen Duplikaten.

**E21 – Eigener Ladejob statt Schreiben in `build_features.py`**
Ein Job = ein Schritt: Fällt Postgres aus, wird nur das Laden wiederholt, nicht die Aggregation. Passt 1:1 auf Airflow-Tasks.

**E22 – Prepared Statement für das DELETE**
Werte werden getrennt vom SQL übertragen (`?` + `setInt`) → Schutz vor SQL-Injection. Der Tabellenname ist eine Konstante im Code.

### 3.5 Robustheit

**E23 – Idempotenz in jedem Schritt**

| Schritt | Mechanismus |
|---|---|
| Buckets anlegen | `BucketAlreadyOwnedByYou` wird als „existiert schon“ behandelt |
| Ingestion | Download nur, wenn Datei fehlt; Upload überschreibt denselben Key |
| clean_trips, build_features | `mode("overwrite")` + `spark.sql.sources.partitionOverwriteMode=dynamic` → nur der verarbeitete Monat wird ersetzt |
| load_postgres | `DELETE … WHERE year/month`, danach `append` |

Nachgewiesen: Mehrfache Läufe für Januar und Februar liefern identische Zeilenzahlen.
Idempotenz ist die Voraussetzung dafür, dass Retries und manuelles Wiederholen gefahrlos sind.

**E24 – Ein Lauf pro Monat (Parameter `jahr monat`)**
Fehler bleiben auf einen Monat begrenzt; einzelne Monate können nachgeladen oder wiederholt werden; jeder Lauf ist in Spark-UI und Airflow eindeutig benannt.
Preis: einige Sekunden Startzeit pro Spark-Anwendung.

**E25 – Gezielte Fehlerbehandlung statt alles abfangen**
Nur erwartete Fehler werden behandelt (`HTTPError` 403 = Monat noch nicht veröffentlicht), alles andere wird weitergeworfen.
Im Airflow-Modus führt jeder Fehler zu Exit-Code ≠ 0 → Task rot, Folgetasks `upstream_failed` → kein Weiterarbeiten auf leeren oder halben Daten.

### 3.6 Orchestrierung

**E26 – Airflow statt Cron oder Shell-Skript**
DAG mit Abhängigkeiten, Status je Task, Logs, Retries, Parameterformular und Historie in einer Oberfläche.
Cron kennt keine Abhängigkeiten und keine Wiederholung einzelner Schritte.

**E27 – `airflow standalone` in einem Container**
Alle Airflow-Komponenten + SQLite in einem Container (ca. 850 MB RAM). Für Lernen und Einzelrechner ausreichend;
in Produktion getrennte Container und eine PostgreSQL-Metadatenbank (wie in der Referenzlösung). Der DAG selbst bliebe unverändert.

**E28 – Spark-Driver im Airflow-Container (Client-Modus)**
Tasks laufen im Airflow-Container, daher braucht er Java 17, `pyspark==4.0.1` und dieselben Jars wie das Spark-Image.
Spark-, Python- (3.10) und Java-Version müssen auf Driver- und Executor-Seite übereinstimmen.
`spark.driver.host airflow` (Service-Name) + `bindAddress 0.0.0.0`, damit die Executors den Driver zurückrufen können.
Eine gemeinsame `spark-defaults.conf` für beide Images, Driver-spezifische Zeilen in `spark-driver.conf` angehängt.

**E29 – `BashOperator` mit `spark-submit` statt `SparkSubmitOperator`**
Führt exakt den von Hand getesteten Befehl aus; keine zusätzliche Provider-Bibliothek und keine Airflow-Connection nötig.

**E30 – Retries klein (2), `max_active_runs=1`**
Retries helfen bei vorübergehenden Fehlern (Netzwerk, Neustart eines Dienstes), nicht bei dauerhaften (fehlende Datei, Bug) – deshalb wenige.
Nur ein Lauf gleichzeitig: Der Worker hat nur 2 Cores, und zwei parallele Läufe für denselben Monat würden sich bei DELETE/append in die Quere kommen.

---

## 4. Bekannte Grenzen und mögliche Erweiterungen

| Grenze | Auswirkung | mögliche Lösung |
|---|---|---|
| Zugangsdaten im Klartext in der bewusst versionierten `.env`, SeaweedFS ohne echte Benutzer | nur lokal vertretbar; für eigenen Einsatz Werte in `.env` ändern | `.env` aus dem Repository nehmen bzw. Secrets-Manager, getrennte S3-Identitäten je Dienst |
| DELETE + append nicht atomar | kurzes Fenster ohne den Monat in Postgres; Wiederholen repariert | beides in einer Transaktion bzw. Staging-Tabelle + Umbenennen |
| Kein Zeitplan im DAG (`schedule=None`) | Läufe werden manuell gestartet | monatlicher Cron-Zeitplan mit Verzögerung (TLC veröffentlicht ca. 2 Monate später) |
| Retries auch bei dauerhaften Fehlern | unnötige Wartezeit | `AirflowFailException` bei HTTP 403 |
| Ein einzelner Worker | begrenzte Parallelität | weitere Worker hinzufügen, ohne Codeänderung |
| bronze-Partitionen `month=01`, silver/gold `month=1` | uneinheitliche Ordnernamen (fachlich unkritisch) | einheitliches Format festlegen |
| Vollständigkeit der Quelle wird nicht geprüft | Abstimmung beginnt erst bei bronze; ein abgebrochener Download (Teildatei bleibt liegen und gilt als „vorhanden“) fällt nicht auf | Download in `.tmp`-Datei + Umbenennen, Dateigröße/SHA-256 und Zeilenzahl protokollieren |
| Quarantäne-Schwelle fest bei 5 % | Abwägung zwischen Fehlalarm (zu niedrig) und übersehenem Fehler (zu hoch) | relative Schwelle, z. B. gegenüber dem Mittel der letzten Monate |

---

## 5. Begriffe

| Begriff | Bedeutung |
|---|---|
| Idempotenz | Mehrfaches Ausführen liefert dasselbe Ergebnis wie einmaliges |
| Partition Pruning | Spark liest nur die Ordner, die zum Filter passen |
| Driver / Executor | Driver plant und verteilt Tasks; Executors verarbeiten die Daten |
| Client-Modus | Driver läuft beim Aufrufer (Airflow), Executors im Cluster |
| Lazy Evaluation | Spark führt erst bei einer Aktion (`count`, `write`) aus |
| DAG | gerichteter azyklischer Graph der Tasks und ihrer Abhängigkeiten |
| XCom | Austausch kleiner Werte zwischen Airflow-Tasks |
| Jinja-Template | Platzhalter wie `{{ params.monat }}`, zur Laufzeit ersetzt |
| Medallion-Architektur | Schichtung bronze → silver → gold nach Veredelungsgrad |
| Abstimmungsprüfung | Summen über Stufen vergleichen, um Verluste/Duplikate auszuschließen |
