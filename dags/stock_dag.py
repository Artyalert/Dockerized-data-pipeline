from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests, psycopg2, os

def fetch_and_store():
    api_key = os.getenv("STOCK_API_KEY")
    url = f"https://www.alphavantage.co/query?function=TIME_SERIES_DAILY&symbol=IBM&apikey={api_key}"
    
    try:
        response = requests.get(url)
        response.raise_for_status()
        data = response.json()

        time_series = data.get("Time Series (Daily)", {})
        if not time_series:
            raise ValueError("Missing stock data")
        
        latest_date = sorted(time_series.keys())[-1]
        stock_info = time_series[latest_date]
        open_price = stock_info.get("1. open")
        high_price = stock_info.get("2. high")
        low_price = stock_info.get("3. low")
        close_price = stock_info.get("4. close")
        volume = stock_info.get("5. volume")

        conn = psycopg2.connect(
            host="postgres",
            database="stockdb",
            user="airflow",
            password="airflow"
        )
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS stock_data (
                date DATE PRIMARY KEY,
                open FLOAT,
                high FLOAT,
                low FLOAT,
                close FLOAT,
                volume BIGINT
            )
        """)
        cursor.execute("""
            INSERT INTO stock_data (date, open, high, low, close, volume)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (date) DO NOTHING
        """, (latest_date, open_price, high_price, low_price, close_price, volume))
        conn.commit()
        cursor.close()
        conn.close()
    
    except Exception as e:
        print(f"Error fetching/storing stock data: {e}")

default_args = {
    "owner": "aryan",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    "stock_pipeline",
    default_args=default_args,
    description="Fetch stock data daily and store in PostgreSQL",
    schedule_interval=timedelta(days=1),
    start_date=datetime(2023, 1, 1),
    catchup=False,
) as dag:

    task = PythonOperator(
        task_id="fetch_and_store_stock",
        python_callable=fetch_and_store
    )

    task
