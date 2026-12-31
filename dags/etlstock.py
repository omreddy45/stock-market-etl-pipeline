from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import task
from pendulum import datetime
from dotenv import load_dotenv
import os
import time

load_dotenv()

POSTGRES_CONN_ID='postgres_default'
API_CONN_ID='stock_data_api'
API=os.getenv("API")
symbols = [
    'RELIANCE.BSE',
    'TCS.BSE',
    'INFY.BSE',
    'SBIN.BSE',
    'HDFCBANK.BSE'
]

default_args={
    'owner': 'airflow',
    'start_date': datetime(2026, 12, 31, tz="Asia/Kolkata")
}

## DAG
with DAG (dag_id='stock_etl_pipeline',
          default_args=default_args,
          schedule='@daily',
          catchup=False) as dags:

    @task(max_active_tis_per_dag=1)
    def extract_stock_data(symbol):

        http_hook=HttpHook(http_conn_id=API_CONN_ID, method='GET')

        params={
            'function': 'TIME_SERIES_DAILY',
            'symbol': symbol,
            'outputsize': 'compact',
            'apikey': API 
        }

        endpoint = f'/query'

        response = http_hook.run(endpoint, data=params)
        time.sleep(2)

        data = response.json()

        if not data.get("Time Series (Daily)"):
            raise ValueError(
                f"Failed to fetch data for {symbol}. "
                f"API Response: {data}"
        )

        time_series = data["Time Series (Daily)"]

        latest_date = max(time_series.keys())

        return {
            "symbol": symbol,
            "date": latest_date,
            "stock_data": time_series[latest_date]
        }

    @task()
    def transform_stock_data(data):

        transformed_data = {
            'symbol': data['symbol'],
            'date': data['date'],
            'open': float(data['stock_data']['1. open']),
            'high': float(data['stock_data']['2. high']),
            'low': float(data['stock_data']['3. low']),
            'close': float(data['stock_data']['4. close']),
            'volume': int(data['stock_data']['5. volume'])
        }

        return transformed_data

    @task(max_active_tis_per_dag=1)
    def load_stock_data(transformed_data):

        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = pg_hook.get_conn()
        cursor = conn.cursor()

        cursor.execute("""
        CREATE TABLE IF NOT EXISTS stock_data (
            symbol VARCHAR(30) NOT NULL,
            date DATE NOT NULL,
            open NUMERIC(15, 4),
            high NUMERIC(15, 4),
            low NUMERIC(15, 4),
            close NUMERIC(15, 4),
            volume BIGINT,
            timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

            PRIMARY KEY (symbol, date)
        );
        """)

        cursor.execute("""
        INSERT INTO stock_data (symbol, date, open, high, low, close, volume)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (symbol, date) DO UPDATE SET
            open = EXCLUDED.open,
            high = EXCLUDED.high,
            low = EXCLUDED.low,
            close = EXCLUDED.close,
            volume = EXCLUDED.volume,
            timestamp = CURRENT_TIMESTAMP
        """, (
            transformed_data['symbol'],
            transformed_data['date'],
            transformed_data['open'],
            transformed_data['high'],
            transformed_data['low'],
            transformed_data['close'],
            transformed_data['volume']
        ))

        conn.commit()
        cursor.close()
        conn.close()

    stock_data = extract_stock_data.expand(symbol=symbols)

    transformed_data = transform_stock_data.expand(data=stock_data)

    load_stock_data.expand(transformed_data=transformed_data)