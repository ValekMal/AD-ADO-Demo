from datetime import datetime
from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


@dag(
    dag_id="UNI_demo_count",
    start_date=datetime(2026, 1, 1),
    schedule=None,  # Trigger manually; change to e.g. "@daily" if needed
    catchup=False,
    tags=["postgres", "uni", "demo"],
)
def count_demo_uni_dag():
    @task
    def print_record_count():
        # Connect using the saved Airflow connection ID 'uni'
        hook = PostgresHook(postgres_conn_id="uni")

        # Execute the count query against the demo_uni table
        result = hook.get_first("SELECT COUNT(*) FROM demo_uni;")
        record_count = result[0] if result else 0

        # Output the count to the Airflow task console/logs
        print(f"Total records in demo_uni: {record_count}")
        return record_count

    print_record_count()


count_demo_uni_dag()
