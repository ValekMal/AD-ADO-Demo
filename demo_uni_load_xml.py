import os
import xml.etree.ElementTree as ET
from datetime import datetime
from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


@dag(
    dag_id="UNI_demo_load_XML",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["postgres", "xml", "uni"],
)
def load_xml_to_customers_landing():

    @task
    def parse_and_load_xml():
        input_file = "/var/opt/data/xml/customers.xml"

        if not os.path.exists(input_file):
            raise FileNotFoundError(f"XML file not found at {input_file}")

        tree = ET.parse(input_file)
        root = tree.getroot()

        # Capture a single Python timestamp for the load batch
        loaded_at_ts = datetime.now()

        # Helper to convert empty XML tags back to None (NULL in Postgres)
        def get_text(element, tag):
            child = element.find(tag)
            if child is None or child.text is None or child.text.strip() == "":
                return None
            return child.text.strip()

        rows_to_insert = []
        for customer in root.findall("customer"):
            customer_id = get_text(customer, "customer_id")
            first_name = get_text(customer, "first_name")
            last_name = get_text(customer, "last_name")
            email = get_text(customer, "email")
            phone = get_text(customer, "phone")
            city = get_text(customer, "city")

            is_active_raw = get_text(customer, "is_active")
            is_active = (
                is_active_raw.lower() in ("true", "t", "1", "yes")
                if is_active_raw is not None
                else None
            )

            created_at_raw = get_text(customer, "created_at")
            created_at = (
                datetime.fromisoformat(created_at_raw)
                if created_at_raw is not None
                else None
            )

            rows_to_insert.append(
                (
                    int(customer_id) if customer_id is not None else None,
                    first_name,
                    last_name,
                    email,
                    phone,
                    city,
                    is_active,
                    created_at,
                    loaded_at_ts,
                )
            )

        if not rows_to_insert:
            print("No customer records found in XML. Nothing to insert.")
            return

        insert_sql = """
            INSERT INTO public.customers_landing (
                customer_id,
                first_name,
                last_name,
                email,
                phone,
                city,
                is_active,
                created_at,
                loaded_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);
        """

        hook = PostgresHook(postgres_conn_id="uni")
        conn = hook.get_conn()
        cursor = conn.cursor()

        try:
            cursor.executemany(insert_sql, rows_to_insert)
            conn.commit()
            print(
                f"Successfully loaded {len(rows_to_insert)} rows into "
                f"public.customers_landing at {loaded_at_ts}"
            )
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()
            conn.close()

    parse_and_load_xml()


load_xml_to_customers_landing()
