import os
import requests
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

from tasks.load_staging import load_staging_tables
from tasks.build_dimensions import (
    build_dim_customer,
    build_dim_track,
    build_dim_employee,
    build_dim_date,
)
from tasks.build_fact import build_fact_sales
from tasks.quality_check import data_quality_check


def send_telegram_message(message):
    try:
        bot_token = os.getenv("TELEGRAM_BOT_TOKEN")
        chat_id = os.getenv("TELEGRAM_CHAT_ID")

        if not bot_token or not chat_id:
            print("Missing Telegram configuration")
            return

        url = f"https://api.telegram.org/bot{bot_token}/sendMessage"

        payload = {
            "chat_id": chat_id,
            "text": message,
        }

        response = requests.post(url, json=payload, timeout=10)
        print(response.status_code)
        print(response.text)

    except Exception as e:
        print(f"Telegram Error: {e}")


def notify_failure(context):
    dag_id = context["dag"].dag_id
    task_id = context["task_instance"].task_id
    run_id = context["run_id"]

    message = f"""
❌ Chinook DWH ELT Failed

DAG: {dag_id}
Failed Task: {task_id}
Run ID: {run_id}

Please check Airflow logs.
"""
    send_telegram_message(message)


default_args = {
    "on_failure_callback": notify_failure,
}


with DAG(
    dag_id="chinook_dw_elt_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="0 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    description="ETL pipeline from Chinook OLTP to Data Warehouse",
) as dag:

    load_staging = PythonOperator(
        task_id="load_staging_tables",
        python_callable=load_staging_tables,
    )

    dim_customer = PythonOperator(
        task_id="build_dim_customer",
        python_callable=build_dim_customer,
    )

    dim_track = PythonOperator(
        task_id="build_dim_track",
        python_callable=build_dim_track,
    )

    dim_employee = PythonOperator(
        task_id="build_dim_employee",
        python_callable=build_dim_employee,
    )

    dim_date = PythonOperator(
        task_id="build_dim_date",
        python_callable=build_dim_date,
    )

    fact_sales = PythonOperator(
        task_id="build_fact_sales",
        python_callable=build_fact_sales,
    )

    quality_check = PythonOperator(
        task_id="data_quality_check",
        python_callable=data_quality_check,
    )

    telegram_success = PythonOperator(
        task_id="telegram_success_notification",
        python_callable=lambda: send_telegram_message(
            "✅ Chinook DWH ELT Success\nPipeline finished successfully."
        ),
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    load_staging >> [dim_customer, dim_track, dim_employee, dim_date] >> fact_sales >> quality_check >> telegram_success