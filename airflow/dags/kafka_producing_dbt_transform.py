from datetime import datetime, timedelta
import json
import logging
import os
import time
import requests
from confluent_kafka import Producer
from airflow.decorators import dag, task
from airflow.providers.amazon.aws.operators.ssm import SsmRunCommandOperator
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator

logger = logging.getLogger(__name__)

INSTANCE_ID = os.getenv("EC2_INSTANCE_ID", "i-0679f007b3e66e884")
KAFKA_IP = os.getenv("KAFKA_BOOTSTRAP_IP", "13.51.51.139")
AWS_REGION = os.getenv("AWS_DEFAULT_REGION", "eu-north-1")

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

@dag(
    dag_id="weather_pipeline",
    default_args=default_args,
    description="Open-Meteo ETL Pipeline (TaskFlow)",
    schedule_interval="*/5 * * * *",
    start_date=datetime(2026, 11, 6),
    catchup=False,
    tags=["weather", "etl"],
)
def weather_pipeline():

    @task
    def fetch_and_send_weather():
        conf = {
            "bootstrap.servers": f"{KAFKA_IP}:9093",
            "client.id": "weather-producer",
        }
        producer = Producer(conf)

        cities = [
            ("New York", 40.7128, -74.0060),
            ("Tokyo", 35.6895, 139.6917),
            ("London", 51.5074, -0.1278),
            ("Beijing", 39.9042, 116.4074),
            ("Moscow", 55.7558, 37.6173),
        ]

        lats = ",".join(str(c[1]) for c in cities)
        lons = ",".join(str(c[2]) for c in cities)
        url = (
            f"https://api.open-meteo.com/v1/forecast"
            f"?latitude={lats}&longitude={lons}&current_weather=true"
        )

        headers = {
            "User-Agent": "Mozilla/5.0 (compatible; WeatherETLPipeline/1.0)"
        }

        response = requests.get(url, headers=headers, timeout=15)
        if response.status_code != 200 or not response.text.strip():
            raise RuntimeError(
                f"Open-Meteo returned HTTP {response.status_code}: {response.text[:200]}"
            )

        results = response.json()
        if not isinstance(results, list):
            results = [results]

        sent_count = 0
        for (city, _, _), item in zip(cities, results):
            cw = item.get("current_weather")
            if not cw:
                logger.warning("Missing current_weather for %s: %s", city, item)
                continue

            payload = {
                "city": city,
                "temperature": cw["temperature"],
                "windspeed": cw["windspeed"],
                "timestamp": cw["time"],
            }

            producer.produce(
                "weather_data",
                key=city.encode("utf-8"),
                value=json.dumps(payload).encode("utf-8"),
            )
            producer.poll(0)
            sent_count += 1

        producer.flush(5.0)

        if sent_count == 0:
            raise RuntimeError("Failed to parse weather data for all cities.")

        logger.info("Successfully sent %d/%d city weather records to Kafka.", sent_count, len(cities))


    @task
    def wait_for_s3():
        time.sleep(30)

    run_crawler = GlueCrawlerOperator(
        task_id="run_glue_crawler",
        config={"Name": "weather-raw-crawler"},
        aws_conn_id=None,
        region_name=AWS_REGION,
    )

    run_dbt = SsmRunCommandOperator(
        task_id="run_dbt",
        document_name="AWS-RunShellScript",
        run_command_kwargs={
            "InstanceIds": [INSTANCE_ID],
            "Parameters": {
                "commands": [
                    "cd /home/ubuntu/weather_dbt",
                    "export HOME=/home/ubuntu",
                    "/home/ubuntu/kafka_env/bin/dbt run --profiles-dir /home/ubuntu/.dbt 2>&1",
                ]
            },
        },
        aws_conn_id=None,
        region_name=AWS_REGION,
    )

    send_data = fetch_and_send_weather()
    wait = wait_for_s3()

    send_data >> wait >> run_crawler >> run_dbt

weather_dag = weather_pipeline()
