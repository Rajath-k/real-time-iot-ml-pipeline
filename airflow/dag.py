from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="iot_ml_pipeline",
    start_date=datetime(2024,1,1),
    schedule="*/5 * * * *",
    catchup=False
) as dag:

    train = BashOperator(
        task_id="train_model",
        bash_command="pip install pymongo scikit-learn pandas --quiet && python /ml/train.py"
    )