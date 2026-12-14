from airflow.sdk import dag
from airflow.providers.standard.operators.bash import BashOperator


@dag(schedule=None, catchup=False, tags=["test"])
def spark_test():
    BashOperator(
        task_id="spark_test",
        bash_command="spark-submit /opt/spark-jobs/test_lesen.py",
    )


spark_test()
