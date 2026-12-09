from airflow.sdk import dag, task
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
import subprocess
import json
import os
import time


# ==========================================
# SMART CITY CONFIGURATION
# ==========================================

AWS_REGION = "ap-southeast-2"

S3_BUCKET = "smart-city-datalake-2026-001"

GLUE_DATABASE = "smart_city_db"

GLUE_CRAWLER = "smart-city-gold-crawler"

ATHENA_OUTPUT = f"s3://{S3_BUCKET}/athena-results/"

CREDENTIALS_FILE = Path(
    "/tmp/smart_city_credentials.json"
)

PROJECT_DIR = Path("/opt/smart-city")

HOST_PROJECT_DIR = (
    "/run/desktop/mnt/host/c/Users/Lenovo/AWS_Smart_City"
)

SPARK_IMAGE = (
    "apache/spark:3.5.3-scala2.12-java17-python3-ubuntu"
)

HADOOP_PACKAGE = (
    "org.apache.hadoop:hadoop-aws:3.3.4"
)

KAFKA_PACKAGE = (
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
)

TABLES = [
    "vehicle_analytics",
    "gps_analytics",
    "traffic_analytics",
    "weather_analytics",
    "emergency_analytics",
    "city_daily_summary",
]


# ==========================================
# AWS CREDENTIALS
# ==========================================

def load_credentials():

    if not CREDENTIALS_FILE.exists():
        raise FileNotFoundError(
            "Smart City credentials file missing. "
            "Export AWS credentials from Windows."
        )

    with open(CREDENTIALS_FILE) as file:
        credentials = json.load(file)

    expiration = datetime.fromisoformat(
        credentials["Expiration"].replace("Z", "+00:00")
    )

    remaining = (
        expiration - datetime.now(timezone.utc)
    ).total_seconds()

    if remaining < 120:
        raise RuntimeError(
            "AWS credentials expired or about to expire. "
            "Refresh credentials before running pipeline."
        )

    return credentials


def get_aws_session():

    credentials = load_credentials()

    return boto3.Session(
        aws_access_key_id=credentials["AccessKeyId"],
        aws_secret_access_key=credentials["SecretAccessKey"],
        aws_session_token=credentials["SessionToken"],
        region_name=AWS_REGION,
    )


# ==========================================
# SPARK DOCKER EXECUTION
# ==========================================

def run_spark(script_name, streaming=False):

    script_path = PROJECT_DIR / "spark" / script_name

    if not script_path.is_file():
        raise FileNotFoundError(str(script_path))

    credentials = load_credentials()

    env = os.environ.copy()

    env.update({
        "AWS_ACCESS_KEY_ID": credentials["AccessKeyId"],
        "AWS_SECRET_ACCESS_KEY": credentials["SecretAccessKey"],
        "AWS_SESSION_TOKEN": credentials["SessionToken"],
        "AWS_DEFAULT_REGION": AWS_REGION,
        "AWS_REGION": AWS_REGION,
    })

    packages = HADOOP_PACKAGE

    if streaming:
        packages = f"{KAFKA_PACKAGE},{HADOOP_PACKAGE}"

    command = [
        "docker",
        "run",
        "--rm",
    ]

    if streaming:
        command.extend([
            "--network",
            "container:kafka",
        ])

    command.extend([
        "-e", "AWS_ACCESS_KEY_ID",
        "-e", "AWS_SECRET_ACCESS_KEY",
        "-e", "AWS_SESSION_TOKEN",
        "-e", "AWS_DEFAULT_REGION",
        "-e", "AWS_REGION",

        "--mount",
        f"type=bind,source={HOST_PROJECT_DIR},target=/app",

        "-v",
        "smart-city-ivy:/tmp/.ivy2",

        SPARK_IMAGE,

        "/opt/spark/bin/spark-submit",

        "--master",
        "local[2]",

        "--conf",
        "spark.jars.ivy=/tmp/.ivy2",

        "--conf",
        "spark.hadoop.fs.s3a.endpoint=s3.ap-southeast-2.amazonaws.com",

        "--conf",
        "spark.hadoop.fs.s3a.endpoint.region=ap-southeast-2",

        "--conf",
        "spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.EnvironmentVariableCredentialsProvider",

        "--packages",
        packages,
    ])

    if streaming:
        command.extend([
            "--conf",
            "spark.driver.host=127.0.0.1",

            "--conf",
            "spark.driver.bindAddress=127.0.0.1",
        ])

    command.append(
        f"/app/spark/{script_name}"
    )

    print(f"Starting Spark job: {script_name}")

    subprocess.run(
        command,
        env=env,
        check=True,
        timeout=1800,
    )

    print(f"Spark job completed: {script_name}")


# ==========================================
# AIRFLOW DAG CONFIGURATION
# ==========================================

default_args = {
    "owner": "smart-city",
    "retries": 0,
}


@dag(
    dag_id="smart_city_etl_pipeline",

    description=(
        "End-to-end Kafka, Spark, S3, "
        "Glue and Athena Smart City Pipeline"
    ),

    start_date=datetime(
        2026, 12, 1, tzinfo=timezone.utc
    ),

    schedule=None,

    catchup=False,

    max_active_runs=1,

    default_args=default_args,

    tags=[
        "smart-city",
        "aws",
        "kafka",
        "spark",
        "etl",
        "glue",
        "athena",
    ],
)
def smart_city_etl_pipeline():

    # ======================================
    # TASK 1: START
    # ======================================

    @task
    def start_pipeline():

        print("================================")
        print("SMART CITY ETL PIPELINE STARTED")
        print("================================")


    # ======================================
    # TASK 2: VALIDATE AWS
    # ======================================

    @task
    def validate_aws_credentials():

        session = get_aws_session()

        sts = session.client("sts")
        sts.get_caller_identity()

        s3 = session.client("s3")

        s3.head_bucket(
            Bucket=S3_BUCKET
        )

        print("AWS authentication successful")
        print("Smart City S3 access verified")


    # ======================================
    # TASK 3: KAFKA TO RAW
    # ======================================

    @task
    def kafka_to_raw():

        run_spark(
            "streaming_to_s3.py",
            streaming=True
        )


    # ======================================
    # TASK 4: RAW TO BRONZE
    # ======================================

    @task
    def raw_to_bronze():

        run_spark(
            "raw_to_bronze.py"
        )


    # ======================================
    # TASK 5: BRONZE TO SILVER
    # ======================================

    @task
    def bronze_to_silver():

        run_spark(
            "bronze_to_silver.py"
        )


    # ======================================
    # TASK 6: SILVER TO GOLD
    # ======================================

    @task
    def silver_to_gold():

        run_spark(
            "silver_to_gold.py"
        )


    # ======================================
    # TASK 7: UPDATE AWS GLUE CATALOG
    # ======================================

    @task
    def update_glue_catalog():

        session = get_aws_session()

        glue = session.client("glue")

        crawler = glue.get_crawler(
            Name=GLUE_CRAWLER
        )["Crawler"]

        if crawler["State"] != "READY":
            raise RuntimeError(
                "Glue crawler is already busy."
            )

        previous_start = crawler.get(
            "LastCrawl", {}
        ).get("StartTime")

        glue.start_crawler(
            Name=GLUE_CRAWLER
        )

        print("Glue crawler started")

        deadline = time.monotonic() + 600

        while time.monotonic() < deadline:

            time.sleep(10)

            crawler = glue.get_crawler(
                Name=GLUE_CRAWLER
            )["Crawler"]

            state = crawler["State"]

            print(f"Crawler state: {state}")

            last_crawl = crawler.get("LastCrawl", {})

            new_start = last_crawl.get("StartTime")

            if (
                state == "READY"
                and new_start is not None
                and new_start != previous_start
            ):

                status = last_crawl.get("Status")

                if status != "SUCCEEDED":
                    raise RuntimeError(
                        f"Glue crawler failed: {status}"
                    )

                for table in TABLES:

                    glue.get_table(
                        DatabaseName=GLUE_DATABASE,
                        Name=table,
                    )

                    print(f"Table verified: {table}")

                print("Glue catalog updated successfully")
                return

        raise TimeoutError(
            "Glue crawler completion timeout"
        )


    # ======================================
    # TASK 8: ATHENA DATA VALIDATION
    # ======================================

    @task
    def athena_validation():

        session = get_aws_session()

        athena = session.client("athena")

        query = "\nUNION ALL\n".join(
            (
                f"SELECT '{table}' AS table_name, "
                f"COUNT(*) AS total_rows "
                f"FROM {GLUE_DATABASE}.{table}"
            )
            for table in TABLES
        )

        response = athena.start_query_execution(

            QueryString=query,

            QueryExecutionContext={
                "Database": GLUE_DATABASE
            },

            ResultConfiguration={
                "OutputLocation": ATHENA_OUTPUT
            },

            WorkGroup="primary",
        )

        query_id = response["QueryExecutionId"]

        print(f"Athena Query ID: {query_id}")

        deadline = time.monotonic() + 300

        while time.monotonic() < deadline:

            result = athena.get_query_execution(
                QueryExecutionId=query_id
            )

            status = result[
                "QueryExecution"
            ]["Status"]

            state = status["State"]

            print(f"Athena status: {state}")

            if state == "SUCCEEDED":

                results = athena.get_query_results(
                    QueryExecutionId=query_id
                )

                rows = results["ResultSet"]["Rows"][1:]

                counts = {}

                print("ATHENA DATA VALIDATION RESULTS")

                for row in rows:

                    table = row["Data"][0]["VarCharValue"]

                    count = int(
                        row["Data"][1]["VarCharValue"]
                    )

                    counts[table] = count

                    print(f"{table}: {count} rows")

                if set(counts) != set(TABLES):
                    raise RuntimeError(
                        "Some analytics tables are missing"
                    )

                if any(count == 0 for count in counts.values()):
                    raise RuntimeError(
                        "One or more analytics tables are empty"
                    )

                print("All six analytics tables verified")

                return

            if state in ["FAILED", "CANCELLED"]:

                raise RuntimeError(
                    status.get(
                        "StateChangeReason",
                        state
                    )
                )

            time.sleep(5)

        raise TimeoutError(
            "Athena query timeout"
        )


    # ======================================
    # TASK 9: END PIPELINE
    # ======================================

    @task
    def end_pipeline():

        print("================================")
        print("SMART CITY ETL PIPELINE SUCCESS")
        print("================================")

        print("Kafka ingestion completed")
        print("Bronze processing completed")
        print("Silver processing completed")
        print("Gold processing completed")
        print("Glue catalog updated")
        print("Athena validation completed")


    # ======================================
    # TASK DEPENDENCIES
    # ======================================

    (
        start_pipeline()
        >> validate_aws_credentials()
        >> kafka_to_raw()
        >> raw_to_bronze()
        >> bronze_to_silver()
        >> silver_to_gold()
        >> update_glue_catalog()
        >> athena_validation()
        >> end_pipeline()
    )


smart_city_etl_pipeline()