from datetime import datetime
from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


@dag(
    dag_id="UNI_demo_count",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["postgres", "uni", "demo"],
)
def count_demo_uni_dag():

    @task
    def print_record_count(**context):
        # Извлекаем конфигурацию запуска из контекста
        dag_run = context.get("dag_run")
        conf = dag_run.conf if dag_run and dag_run.conf else {}
        passed_from = conf.get("count_from")
        passed_to = conf.get("count_to")

        hook = PostgresHook(postgres_conn_id="uni")

        # Используем плейсхолдер %s для безопасной подстановки параметра
        if passed_from is not None and passed_to is not None:
            sql = "SELECT COUNT(*) FROM demo_uni WHERE rec between %s and %s;"
            result = hook.get_first(sql, parameters=(passed_from, passed_to))
        else:
            # Резервный вариант, если DAG запустили без параметра
            sql = "SELECT COUNT(*) FROM demo_uni;"
            result = hook.get_first(sql)

        record_count = result[0] if result else 0
        print(f"Filter rec between {passed_from} and {passed_to} | Total records in demo_uni: {record_count}")
        return record_count

    print_record_count()


count_demo_uni_dag()