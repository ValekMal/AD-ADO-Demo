from datetime import datetime
import logging
from airflow.sdk import dag, task
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.postgres.hooks.postgres import PostgresHook

@dag(
    dag_id="UNI_demo_sensor",
    start_date=datetime(2026, 1, 1),
    schedule="@continuous",  # Immediately starts a new DAG run after the previous one finishes
    max_active_runs=1,       # Ensures only one sensor/run is active at a time
    catchup=False,
    tags=["postgres", "sensor", "uni"],
)
def demo_uni_trigger_pipeline():

    # 1. Wait for a row where run = 0 and ts_start IS NULL
    wait_for_trigger = SqlSensor(
        task_id="wait_for_uni_trigger",
        conn_id="uni",
        sql="""
            SELECT 1
            FROM public.demo_uni_trigger
            WHERE run = 0
              AND ts_start IS NULL
            LIMIT 1;
        """,
        poke_interval=15,    # Check every 15 seconds
        timeout=60 * 60 * 1, # Timeout after 1 hour (adjust as needed)
        mode="reschedule",   # Frees up worker slot between checks
        soft_fail=True,       # Marks task as skipped instead of failed on timeout
    )

    # 2. Update the trigger table and log the run to the console
    @task
    def process_and_update_trigger():
        hook = PostgresHook(postgres_conn_id="uni")
        
        # Update the matching row(s) and return the updated values
        update_sql = """
            UPDATE public.demo_uni_trigger
            SET run = 1,
                ts_start = CURRENT_TIMESTAMP
            WHERE run = 0
              AND ts_start IS NULL
            RETURNING run, ts_start;
        """
        updated_records = hook.get_records(update_sql)
        
        if updated_records:
            for row in updated_records:
                logging.info(
                    f"Trigger processed! Updated row -> run: {row[0]}, ts_start: {row[1]}"
                )
        else:
            logging.warning("Sensor succeeded, but no matching rows were found to update.")

    wait_for_trigger >> process_and_update_trigger()

demo_uni_trigger_pipeline()
