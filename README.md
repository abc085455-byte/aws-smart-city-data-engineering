\# AWS Smart City Data Engineering Pipeline



!\[Python](https://img.shields.io/badge/Python-3776AB?logo=python\&logoColor=white)

!\[Apache Kafka](https://img.shields.io/badge/Apache\_Kafka-231F20?logo=apachekafka)

!\[Apache Spark](https://img.shields.io/badge/Apache\_Spark-E25A1C?logo=apachespark\&logoColor=white)

!\[AWS](https://img.shields.io/badge/AWS-FF9900)

!\[Airflow](https://img.shields.io/badge/Apache\_Airflow-017CEE?logo=apacheairflow)

!\[Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker\&logoColor=white)



\## Project Overview



An end-to-end AWS Smart City Data Engineering project designed

to ingest, process, transform, and analyze synthetic city data

using Apache Kafka, PySpark, Amazon S3, AWS Glue, Amazon Athena,

Apache Airflow, and Docker.



The project implements a Medallion Architecture to transform

raw streaming events into analytics-ready datasets.



\## Project Architecture



```mermaid

flowchart TD

&#x20;   A\[Python Data Generator] --> B\[Apache Kafka]

&#x20;   B --> C\[Spark Structured Streaming]

&#x20;   C --> D\[Amazon S3 - Raw Layer]

&#x20;   D --> E\[Bronze Layer - Parquet]

&#x20;   E --> F\[Silver Layer - Cleaned Data]

&#x20;   F --> G\[Gold Layer - Analytics]

&#x20;   G --> H\[AWS Glue Data Catalog]

&#x20;   H --> I\[Amazon Athena]



&#x20;   J\[Apache Airflow] -. Orchestrates .-> C

&#x20;   J -. Orchestrates .-> E

&#x20;   J -. Orchestrates .-> F

&#x20;   J -. Orchestrates .-> G

&#x20;   J -. Orchestrates .-> H

&#x20;   J -. Validates .-> I



&#x20;   K\[AWS IAM and STS] -. Authentication .-> J



&#x20;   style D fill:#3498db,color:#fff

&#x20;   style E fill:#cd7f32,color:#fff

&#x20;   style F fill:#c0c0c0,color:#222

&#x20;   style G fill:#ffd700,color:#222

&#x20;   style J fill:#017cee,color:#fff

&#x20;   style I fill:#7047eb,color:#fff

```



\## Project Objectives



\- Implement streaming data ingestion using Apache Kafka.

\- Build a scalable cloud data lake architecture.

\- Process data using Apache Spark and PySpark.

\- Implement Raw, Bronze, Silver, and Gold layers.

\- Perform data quality validation and deduplication.

\- Automate workflow execution using Apache Airflow.

\- Secure AWS access through IAM and STS.

\- Perform analytical SQL queries using Amazon Athena.



\## Technology Stack



| Technology | Purpose |

|------------|---------|

| Python | Synthetic data generation |

| Apache Kafka | Streaming data ingestion |

| Apache Spark 3.5.3 | Distributed data processing |

| PySpark | Data transformation and ETL |

| Amazon S3 | Cloud data lake storage |

| AWS Glue | Data catalog and schema discovery |

| Amazon Athena | Serverless SQL analytics |

| Apache Airflow 3.1.7 | Workflow orchestration |

| Docker | Containerized execution |

| AWS IAM and STS | Secure authentication |

| Apache Parquet | Columnar data storage |

| SQL | Business analytics |



\## Data Sources



The project generates synthetic smart city data representing

different activities in Lahore, Pakistan.



| Kafka Topic | Description |

|-------------|-------------|

| vehicle\_data | Vehicle speed and fuel information |

| gps\_data | Vehicle location and movement |

| traffic\_data | Traffic congestion and vehicle counts |

| weather\_data | Temperature, humidity and wind speed |

| emergency\_data | Emergency incidents and severity |



All datasets are synthetic and created for educational

and demonstration purposes.



\## Medallion Architecture



\### Raw Layer



\- Ingests Kafka events using Spark Structured Streaming.

\- Stores original events in JSON format.

\- Maintains Kafka offsets using streaming checkpoints.

\- Partitions data by topic and ingestion date.

\- Preserves original source information.



\### Bronze Layer



\- Parses raw JSON data using structured schemas.

\- Converts data into Apache Parquet format.

\- Adds processing timestamps and metadata.

\- Maintains source data traceability.



\### Silver Layer



\- Performs data cleaning and validation.

\- Removes duplicate records.

\- Handles invalid and missing values.

\- Separates invalid records into quarantine.

\- Enriches data with derived attributes.

\- Adds event date and hour information.



\### Gold Layer



Creates business-ready analytical datasets for:



\- Vehicle performance monitoring

\- GPS and location analysis

\- Traffic congestion analysis

\- Weather monitoring

\- Emergency incident analysis

\- Daily smart city performance summaries



\## Apache Airflow Pipeline



The pipeline contains nine sequential tasks.



```mermaid

flowchart TD

&#x20;   A\[start\_pipeline] --> B\[validate\_aws\_credentials]

&#x20;   B --> C\[kafka\_to\_raw]

&#x20;   C --> D\[raw\_to\_bronze]

&#x20;   D --> E\[bronze\_to\_silver]

&#x20;   E --> F\[silver\_to\_gold]

&#x20;   F --> G\[update\_glue\_catalog]

&#x20;   G --> H\[athena\_validation]

&#x20;   H --> I\[end\_pipeline]



&#x20;   style A fill:#198754,color:#fff

&#x20;   style B fill:#198754,color:#fff

&#x20;   style C fill:#198754,color:#fff

&#x20;   style D fill:#198754,color:#fff

&#x20;   style E fill:#198754,color:#fff

&#x20;   style F fill:#198754,color:#fff

&#x20;   style G fill:#198754,color:#fff

&#x20;   style H fill:#198754,color:#fff

&#x20;   style I fill:#198754,color:#fff

```



\## AWS Services



\### Amazon S3



Stores data across the following logical layers:



```text

smart-city-data-lake/

├── raw/

├── bronze/

├── silver/

├── gold/

└── athena-results/

```



\### AWS Glue



\- Automatically discovers Gold layer schemas.

\- Creates analytical tables in the Glue Data Catalog.

\- Maintains metadata for Amazon Athena.



\### Amazon Athena



Provides serverless SQL analytics directly on

the Gold layer datasets stored in Amazon S3.



\### AWS IAM and STS



\- Role-based authentication.

\- Temporary one-hour AWS credentials.

\- Project-specific IAM permissions.

\- No permanent access keys required by the current workflow.



\## Project Results



| Metric | Result |

|--------|-------:|

| Kafka topics | 5 |

| Baseline Bronze records | 3,841 |

| Baseline valid Silver records | 3,840 |

| Baseline quarantined records | 1 |

| Gold analytics tables | 6 |

| Successful Airflow tasks | 9/9 |

| Successful DAG execution | 100% |

| Observed pipeline runtime | Approximately 24 minutes |

| Athena validation duration | 7.873 seconds |



The end-to-end Airflow pipeline was successfully

executed on December 9, 2026.



\## Gold Layer Analytics Tables



| Table | Aggregated Rows |

|-------|----------------:|

| vehicle\_analytics | 7 |

| gps\_analytics | 7 |

| traffic\_analytics | 7 |

| weather\_analytics | 1 |

| emergency\_analytics | 7 |

| city\_daily\_summary | 1 |

| Total | 30 |



\## Sample Athena Queries



```sql

SELECT \*

FROM smart\_city\_db.vehicle\_analytics;



SELECT \*

FROM smart\_city\_db.traffic\_analytics;



SELECT \*

FROM smart\_city\_db.emergency\_analytics;



SELECT \*

FROM smart\_city\_db.city\_daily\_summary;

```



\## Repository Structure



```text

aws-smart-city-data-engineering/

├── producer/

│   └── data\_generator.py

├── spark/

│   ├── streaming.py

│   ├── streaming\_to\_s3.py

│   ├── raw\_to\_bronze.py

│   ├── bronze\_to\_silver.py

│   └── silver\_to\_gold.py

├── dags/

│   └── smart\_city\_etl\_dag.py

├── .gitignore

└── README.md

```



\## Getting Started



\### Prerequisites



\- Python

\- Docker and Docker Compose

\- Apache Kafka

\- Apache Spark

\- Apache Airflow

\- AWS CLI

\- AWS account with appropriate permissions

\- Git



\### Clone Repository



```bash

git clone https://github.com/abc085455-byte/aws-smart-city-data-engineering.git



cd aws-smart-city-data-engineering

```



\### Execution Workflow



1\. Configure Kafka and create the five event topics.

2\. Configure the Amazon S3 data lake.

3\. Configure AWS Glue and Amazon Athena.

4\. Configure IAM roles and temporary credentials.

5\. Generate synthetic smart city events.

6\. Deploy the ETL DAG into Apache Airflow.

7\. Trigger the DAG and monitor execution.

8\. Analyze Gold layer data using Amazon Athena.



The current implementation requires environment-specific

configuration of Docker paths, AWS bucket names, credentials,

Kafka connectivity, and Airflow infrastructure.



\## Security



\- AWS IAM role-based access.

\- Temporary STS credentials.

\- Credentials passed through runtime environment variables.

\- Local checkpoints excluded from version control.

\- No hardcoded credentials in the reviewed Airflow DAG.



\## Key Features



\- Streaming data ingestion

\- Cloud data lake

\- Medallion Architecture

\- Distributed data processing

\- Data quality validation

\- Data deduplication

\- Quarantine handling

\- Columnar Parquet storage

\- Workflow orchestration

\- Serverless SQL analytics

\- Role-based authentication



\## Future Improvements



\- Spark performance optimization

\- Incremental ETL processing

\- Automatic AWS credential renewal

\- Scheduled Airflow execution

\- Automated testing

\- Failure handling and retries

\- Monitoring and alerting

\- Portable deployment configuration



\## Project Status



Core pipeline: Successfully implemented and tested.



Airflow orchestration: Successfully verified through

a manually triggered DAG.



Source code: Available on GitHub.



Production-level scheduling and automatic credential

renewal are planned improvements.



\---



Built as a practical AWS Cloud Data Engineering

portfolio project.

