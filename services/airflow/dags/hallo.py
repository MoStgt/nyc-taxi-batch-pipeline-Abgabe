from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator

@dag(schedule=None, catchup=False, tags=["test"])
def hallo():
    sag_hallo = BashOperator(
        task_id="sag_hallo",
        bash_command="echo 'Hallo Welt' $(hostname)"
    )

    @task
    def rechne():
        ergebnis = 1 + 1
        print(f"Ergebnis: {ergebnis}")
        return ergebnis

    sag_hallo >> rechne()

hallo()