from datetime import timedelta

from airflow.sdk import Param, dag
from airflow.providers.standard.operators.bash import BashOperator

JOBS = "/opt/spark-jobs"
MONAT = "{{ params.jahr }} {{ params.monat }}"


@dag(
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "jahr": Param(2024, type="integer", minimum=2009),
        "monat": Param(1, type="integer", minimum=1, maximum=12),
    },
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["nyc-taxi"],
)
def taxi_pipeline():

    ingest = BashOperator(
        task_id="ingest",
        bash_command=f"python /opt/ingestion/ingest.py {MONAT}",
    )

    clean = BashOperator(
        task_id="clean_trips",
        bash_command=f"spark-submit {JOBS}/clean_trips.py {MONAT}",
    )

    features = BashOperator(
        task_id="build_features",
        bash_command=f"spark-submit {JOBS}/build_features.py {MONAT}",
    )

    load = BashOperator(
        task_id="load_postgres",
        bash_command=f"spark-submit {JOBS}/load_postgres.py {MONAT}",
    )
    
    abstimmung = BashOperator(
        task_id="pruefe_abstimmung",
        bash_command=f"spark-submit {JOBS}/pruefe_abstimmung.py {MONAT}",
        retries=0
    )

    ingest >> clean >> features >> load >> abstimmung


taxi_pipeline()