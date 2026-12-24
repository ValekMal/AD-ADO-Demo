import os
import xml.etree.ElementTree as ET
from datetime import datetime
from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


@dag(
    dag_id="UNI_demo_create_XML",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["postgres", "xml", "uni"],
)
def export_customers_to_xml():

    @task
    def extract_and_save_xml():
        output_dir = "/var/opt/data/xml"
        output_file = os.path.join(output_dir, "customers.xml")

        # Ensure the target directory exists on the Airflow worker
        os.makedirs(output_dir, exist_ok=True)

        # Query PostgreSQL using the saved 'uni' connection
        hook = PostgresHook(postgres_conn_id="uni")
        conn = hook.get_conn()
        cursor = conn.cursor()

        try:
            cursor.execute("SELECT * FROM public.customers;")
            rows = cursor.fetchall()
            # Extract column names dynamically from cursor metadata
            columns = [desc[0] for desc in cursor.description]
        finally:
            cursor.close()
            conn.close()

        # Build the XML structure
        root = ET.Element("customers")
        for row in rows:
            record = ET.SubElement(root, "customer")
            for col_name, value in zip(columns, row):
                field = ET.SubElement(record, str(col_name))
                field.text = "" if value is None else str(value)

        # Format with indentation (available in Python 3.9+) and write to disk
        tree = ET.ElementTree(root)
        ET.indent(tree, space="  ", level=0)
        tree.write(output_file, encoding="utf-8", xml_declaration=True)

        print(f"Successfully exported {len(rows)} rows to {output_file}")

    extract_and_save_xml()


export_customers_to_xml()
