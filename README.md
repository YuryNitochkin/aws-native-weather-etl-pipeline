# AWS-Native Weather ETL Pipeline (Open-Meteo → Kafka → S3 → dbt → Superset)

![AWS](https://img.shields.io/badge/AWS-FF9900?logo=amazonwebservices&logoColor=white&style=for-the-badge)
![Airflow](https://img.shields.io/badge/Airflow-017CEE?logo=apacheairflow&logoColor=white&style=for-the-badge)
![Kafka](https://img.shields.io/badge/Kafka-231F20?logo=apachekafka&logoColor=white&style=for-the-badge)
![S3](https://img.shields.io/badge/S3-569A31?logo=amazons3&logoColor=white&style=for-the-badge)
![dbt](https://img.shields.io/badge/dbt-FF694B?logo=dbt&logoColor=white&style=for-the-badge)
![Superset](https://img.shields.io/badge/Superset-20A6C9?logo=apachesuperset&logoColor=white&style=for-the-badge)


A fully automated, end-to-end Data Engineering pipeline that ingests real-time weather data from the Open-Meteo API, streams it through Apache Kafka (hosted on AWS EC2), stores it in an S3 Data Lake, transforms it with dbt, and visualizes it in Apache Superset.

The entire infrastructure is orchestrated by Apache Airflow, and the local demo can be launched with a single `./start.sh` command — **with zero AWS CLI setup or static credentials required**.

## Dashboard Preview

![AWS-Native Weather Superset Dashboard](image.png)

## Tech Stack

- **Ingestion:** Python, Apache Kafka (KRaft, EC2)
- **Orchestration:** Apache Airflow (Local Docker)
- **Storage (Data Lake):** AWS S3 (Raw JSON & Silver/Gold Parquet)
- **Catalog & Query:** AWS Glue, Amazon Athena
- **Transformation:** dbt (`dbt-athena`)
- **Visualization:** Apache Superset (Local Docker)
- **Security & Auth:** Serverless AWS Lambda STS Broker, AWS IAM (`AssumeRole`), AWS SSM
- **Infrastructure:** AWS EC2, Docker, Docker Compose, Systemd

## Prerequisites (Local Machine)

To run this pipeline locally, only minimal standard tools are required (no AWS CLI or manual credential configuration needed):

- **Docker & Docker Compose (v2+):** For running Apache Airflow, Superset, and ephemeral bootstrap tasks.
- **Python 3.9+ & curl:** For fetching temporary STS tokens and injecting Superset connection configs.
- **Git:** For cloning the repository.

## Architecture

```mermaid
graph TD
    classDef api fill:#10B981,stroke:#047857,stroke-width:2px,color:#ffffff,rx:8,ry:8
    classDef python fill:#3776AB,stroke:#FFD43B,stroke-width:2px,color:#ffffff,rx:8,ry:8
    classDef kafka fill:#F37021,stroke:#231F20,stroke-width:2px,color:#ffffff,rx:8,ry:8
    classDef aws fill:#FF9900,stroke:#232F3E,stroke-width:2px,color:#ffffff,rx:8,ry:8
    classDef dbt fill:#FF694B,stroke:#FFFFFF,stroke-width:2px,color:#ffffff,rx:8,ry:8
    classDef airflow fill:#017CEE,stroke:#FFFFFF,stroke-width:2px,color:#ffffff,rx:8,ry:8
    classDef superset fill:#20A7C9,stroke:#FFFFFF,stroke-width:2px,color:#ffffff,rx:8,ry:8

    API["Open-Meteo API"]:::api
    LAMBDA["AWS Lambda STS Broker<br/>(1h Temp Credentials)"]:::aws
    AF["Airflow (DAG)"]:::airflow
    PROD["Producer (@task)"]:::python
    KAFKA["Kafka Broker (EC2, KRaft)"]:::kafka
    CONS["Consumer (Python, Systemd)"]:::python
    S3_RAW["S3 (Raw JSON)"]:::aws
    GLUE["Glue Crawler"]:::aws
    DBT["dbt (Athena)"]:::dbt
    S3_GOLD["S3 (Silver/Gold Parquet)"]:::aws
    ATHENA["Amazon Athena"]:::aws
    SUPS["Superset"]:::superset

    LAMBDA -.->|STS Creds| AF
    LAMBDA -.->|STS Creds| SUPS
    API ==> PROD
    AF -.->|Trigger| PROD
    PROD ==>|Port 9093| KAFKA
    KAFKA ==>|Port 9092| CONS
    CONS ==> S3_RAW
    AF -.->|SSM Command| DBT
    S3_RAW ==> GLUE
    GLUE ==> DBT
    DBT ==> S3_GOLD
    S3_GOLD ==> ATHENA
    ATHENA ==> SUPS

    linkStyle default stroke:#4B5563,stroke-width:2px
```

## How to Run

```bash
git clone https://github.com/YuryNitochkin/aws-native-weather-etl-pipeline.git
cd aws-native-weather-etl-pipeline
chmod +x start.sh
./start.sh
```

The script automatically:
1. Fetches short-lived (1-hour) temporary AWS STS credentials from a **Serverless AWS Lambda Broker**.
2. Injects the temporary credentials into `.env` (for Airflow) and updates the Superset `dashboard_export.zip` database connection in memory.
3. Checks and wakes up the EC2 Kafka/dbt instance (`boto3` inside an ephemeral Docker container) and waits until it is running.
4. Builds and starts local Airflow and Superset services via Docker Compose.
5. Waits for the `weather_pipeline` Airflow DAG to complete end-to-end (API fetch → Kafka → S3 → Glue Crawler → dbt run).

Once the script finishes, open:
- **Superset Dashboard:** `http://localhost:8088` (`admin` / `admin`)
- **Airflow UI:** `http://localhost:8080` (`admin` / `admin`)

To tear down local containers and stop the EC2 instance:
```bash
chmod +x stop.sh
./stop.sh
```

## AWS Infrastructure Setup (How It Was Built)

While the local demo only requires running `./start.sh`, the underlying AWS infrastructure was provisioned to demonstrate practical cloud engineering skills:

### 1. Compute (EC2)
- **Instance:** `t3.small` running Ubuntu 22.04 LTS (with auto-stop safeguard enabled to prevent idle billing).
- **Networking:** Elastic IP attached to maintain a static public IP for Kafka. Security Groups restrict SSH (port 22) and expose Kafka (port 9093) for the producer.
- **Memory Tuning:** Due to the 2 GB RAM limit, Kafka JVM heap was tuned (`-Xmx256M`, `-XX:-UseLargePages`) to prevent `mmap` allocation failures.
- **Bootstrapping:** Kafka and the Python S3 Consumer are managed as `systemd` services (`kafka.service` and `consumer.service`) to start automatically on boot.

### 2. Zero-Secret Security & IAM (Least Privilege)
- **Serverless STS Credential Broker (AWS Lambda):** Instead of requiring reviewers to install `aws-cli` or store static IAM keys, `start.sh` requests temporary credentials from an AWS Lambda Function URL (`sts:AssumeRole`).
- **Scoped Demo Role:** The assumed role follows strict least-privilege boundaries — allowing only starting/stopping the specific demo EC2 instance (`i-0679f007b3e66e884`), sending SSM shell commands to it, running the `weather-raw-crawler`, querying Athena, and accessing the `aws-native-weather-data` S3 bucket. Creation of new EC2 instances (`ec2:RunInstances`) is completely disallowed.
- **EC2 Instance Profile (`EC2-SSM-Role`):** Grants the EC2 instance direct access to S3, Glue, Athena, and AWS Systems Manager without SSH keys.

### 3. Data Lake (S3 & Glue)
- **S3 Bucket (`aws-native-weather-data`):** Stores raw JSON events (`raw/weather/`), Athena staging outputs, and transformed Parquet tables (`silver/`, `gold/`).
- **Glue Crawler (`weather-raw-crawler`):** Triggered by Airflow to scan `raw/weather/` and register new daily partitions in the AWS Glue Data Catalog.

### 4. Orchestration & Access Flow
- **AWS SSM (`SsmRunCommandOperator`):** Airflow triggers `dbt run` on the EC2 instance remotely via Systems Manager without opening SSH ports or distributing `.pem` keys.
- **Dynamic Superset Provisioning:** `start.sh` injects fresh STS credentials directly into `dashboard_export.zip` before Superset boots, so charts immediately query Amazon Athena out of the box.

## Architectural Decisions & Trade-offs

1. **Kafka on EC2 (not local Docker):** Demonstrates real-world cloud networking, Security Groups, `systemd` service management, and JVM memory tuning on a constrained `t3.small` instance.
2. **dbt on EC2 (not locally):** Executes directly against Athena using the EC2 instance's IAM Role, keeping data transformations inside AWS.
3. **Superset locally in Docker:** Keeps the EC2 instance lightweight (`t3.small`, 2 GB RAM) while giving reviewers instant browser access to pre-built dashboards.
4. **Serverless STS Broker (AWS Lambda):** Eliminates external CLI dependencies (`aws-cli`) for portfolio reviewers while keeping cloud permissions short-lived (1 hour) and strictly scoped.

## Limitations

1. **API Rate Limits:** The free Open-Meteo API occasionally returns `503 Service Unavailable`; Airflow tasks handle transient errors gracefully and retry on schedule.
2. **Timeline Gaps:** Because the EC2 instance runs on demand and stops automatically when idle to save costs, historical timelines reflect periods when the demo was active.
3. **Token Expiration:** Temporary STS credentials expire after **1 hour**. If Athena queries fail after an hour of inactivity, re-run `./start.sh` to refresh credentials.
4. **Demo Credentials:** Local Airflow and Superset use `admin` / `admin` strictly for local demonstration purposes.
