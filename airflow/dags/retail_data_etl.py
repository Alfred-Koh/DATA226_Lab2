from airflow import DAG
from airflow.decorators import task
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.models import Variable
from ucimlrepo import fetch_ucirepo
import pandas as pd
import logging

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

SNOWFLAKE_ORDERS_TABLE_NAME = Variable.get("SNOWFLAKE_ORDERS_TABLE_NAME")


def get_snowflake_conn():
    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    conn = hook.get_conn()
    return conn.cursor()


@task
def extract():
    online_retail = fetch_ucirepo(id=352)
    df = online_retail.data.original
    return df


@task
def transform(df):
    df = df.dropna(subset=['CustomerID'])
    df['CustomerID'] = df['CustomerID'].astype(int)
    df['InvoiceDate'] = pd.to_datetime(df['InvoiceDate']).dt.date
    return df


@task
def load(df):
    cursor = get_snowflake_conn()

    try:
        cursor.execute("BEGIN;")
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS raw.{SNOWFLAKE_ORDERS_TABLE_NAME} (
                invoice_no VARCHAR(50),
                stock_code VARCHAR(50),
                description VARCHAR(500),
                quantity INTEGER,
                invoice_date TIMESTAMP,
                unit_price DECIMAL(10,2),
                customer_id INTEGER,
                country VARCHAR(100),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
            )
        """)
        cursor.execute(f'DELETE FROM raw.{SNOWFLAKE_ORDERS_TABLE_NAME};')

        chunk_size = 1000
        total_inserted = 0
        for i in range(0, len(df), chunk_size):
            chunk = df.iloc[i:i+chunk_size]

            insert_sql = f"""
                INSERT INTO raw.{SNOWFLAKE_ORDERS_TABLE_NAME}
                (invoice_no, stock_code, description, quantity, invoice_date, 
                 unit_price, customer_id, country)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """

            data = list(chunk.itertuples(index=False, name=None))
            cursor.executemany(insert_sql, data)
            total_inserted += len(data)
            logger.info(f"Inserted {total_inserted} rows so far...")

        cursor.execute("COMMIT;")
    except Exception as e:
        cursor.execute('ROLLBACK;')
        print(e)
        raise e


with DAG(
    'retail_data_etl',
    tags=['etl']
) as dag:
    df = extract()
    transformed = transform(df)
    load = load(transformed)

    trigger_forecast = TriggerDagRunOperator(
        task_id="trigger_elt_pipeline",
        trigger_dag_id="sales_data_elt",
        wait_for_completion=False,
        reset_dag_run=True,
        poke_interval=60,
    )

    load >> trigger_forecast
