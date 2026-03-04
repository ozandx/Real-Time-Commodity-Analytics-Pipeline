# ==========================================
# commodity_etl.py
# Alpha Vantage → BigQuery (5 Commodities)
# ==========================================

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import pandas as pd
from google.cloud import bigquery
import os
import time

# ==========================================

COMMODITIES = [
    "WTI",           # Crude Oil
    "XAUUSD",        # Gold
    "XAGUSD",        # Silver
    "NATURAL_GAS",   # Natural Gas
    "COPPER"         # Copper
]

# ==========================================

PROJECT_ID = os.getenv("GCP_PROJECT_ID")
DATASET = os.getenv("BQ_DATASET")
TABLE = "commodity_raw"
API_KEY = os.getenv("ALPHA_VANTAGE_API_KEY")

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

def extract_and_load():

    all_records = []

    for symbol in COMMODITIES:

        print(f"Fetching data for {symbol}")

        url = f"https://www.alphavantage.co/query?function=TIME_SERIES_DAILY&symbol={symbol}&apikey={API_KEY}"

        response = requests.get(url)
        data = response.json()

        time_series = data.get("Time Series (Daily)", {})

        if not time_series:
            print(f"No data returned for {symbol}")
            continue

        for date, values in time_series.items():
            all_records.append({
                "Ticker": symbol,
                "Date": date,
                "Open": float(values["1. open"]),
                "High": float(values["2. high"]),
                "Low": float(values["3. low"]),
                "Close": float(values["4. close"]),
                "Volume": int(values["5. volume"]),
                "Timestamp": datetime.utcnow()
            })

        # Avoid API rate limit (free tier: 5 calls/minute)
        time.sleep(12)

    if not all_records:
        raise ValueError("No commodity data extracted")

    df = pd.DataFrame(all_records)
    df["Date"] = pd.to_datetime(df["Date"])

    client = bigquery.Client(project=PROJECT_ID)

    table_id = f"{PROJECT_ID}.{DATASET}.{TABLE}"

    job_config = bigquery.LoadJobConfig(
        write_disposition="WRITE_APPEND",
        autodetect=True,
    )

    job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
    job.result()

    print("Data successfully loaded to BigQuery")

with DAG(
    dag_id="commodity_etl",
    default_args=default_args,
    description="Load 5 Commodities from Alpha Vantage to BigQuery",
    schedule_interval="@hourly",
    start_date=datetime(2020, 1, 1),
    catchup=False,
) as dag:

    etl_task = PythonOperator(
        task_id="extract_and_load",
        python_callable=extract_and_load,
    )

    etl_task