from datetime import datetime, timedelta
import os

from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.operators.bash import BashOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.providers.postgres.hooks.postgres import PostgresHook
from dotenv import load_dotenv

load_dotenv()

SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
RAW_LOGS_PATH = os.getenv(
    "RAW_LOGS_PATH",
    "/opt/airflow/data/raw_logs",
)

SPARK_JOB_PATH = "/opt/airflow/spark_jobs/log_processor.py"
POSTGRES_JDBC_JAR = "/opt/airflow/jars/postgresql-42.7.4.jar"

default_args = {
    "owner": "velabisekh",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="realtime_log_monitoring_pipeline",
    default_args=default_args,
    description="Processes application logs every five minutes",
    schedule="*/5 * * * *",
    start_date=datetime(2025, 6, 1),
    catchup=False,
    tags=["logs", "monitoring"],
) as dag:

    def check_logs_exist(**context):
        if not os.path.isdir(RAW_LOGS_PATH):
            raise FileNotFoundError(
                f"Raw logs directory does not exist: {RAW_LOGS_PATH}"
            )

        files = [
            entry.name
            for entry in os.scandir(RAW_LOGS_PATH)
            if entry.is_file() and entry.name.lower().endswith(".json")
        ]

        file_count = len(files)

        context["ti"].xcom_push(
            key="file_count",
            value=file_count,
        )

        print(f"Found {file_count} JSON log files.")

        return file_count > 0

    def log_run_to_db(**context):
        ti = context["ti"]
        dag_run = context["dag_run"]

        check_task = dag_run.get_task_instance("check_logs_exist")
        spark_task = dag_run.get_task_instance("run_spark_log_processor")

        file_count = (
            ti.xcom_pull(
                task_ids="check_logs_exist",
                key="file_count",
            ) or 0
        )

        if check_task.state != "success":
            status = "FAILED"
        elif spark_task.state == "success":
            status = "SUCCESS"
        elif spark_task.state == "skipped":
            status = "SKIPPED"
        else:
            status = "FAILED"

        hook = PostgresHook(
            postgres_conn_id="log_monitoring_db"
        )

        hook.run(
            """
            INSERT INTO pipeline_runs
                (dag_run_id, run_ts, files_processed, status)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (dag_run_id)
            DO UPDATE SET
                run_ts = EXCLUDED.run_ts,
                files_processed = EXCLUDED.files_processed,
                status = EXCLUDED.status
            """,
            parameters=(
                dag_run.run_id,
                datetime.utcnow(),
                file_count,
                status,
            ),
        )

        print(
            f"Pipeline run recorded: dag_run_id={dag_run.run_id}, "
            f"status={status}, files_processed={file_count}"
        )

    check_logs = ShortCircuitOperator(
        task_id="check_logs_exist",
        python_callable=check_logs_exist,
        ignore_downstream_trigger_rules=False,
    )

    run_spark_job = BashOperator(
        task_id="run_spark_log_processor",
        bash_command=(
            f"spark-submit "
            f"--master '{SPARK_MASTER}' "
            f"--jars {POSTGRES_JDBC_JAR} "
            f"{SPARK_JOB_PATH}"
        ),
    )

    log_run = PythonOperator(
        task_id="log_run_to_db",
        python_callable=log_run_to_db,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    check_logs >> run_spark_job >> log_run
