#!/bin/bash
set -eo pipefail

# Configuration
INSTANCE_ID="i-0679f007b3e66e884"
LAMBDA_URL="https://7v4f5ndm3k4ajcylsox4hpnakq0qwgdv.lambda-url.eu-north-1.on.aws/"

echo "=== Starting Open-Meteo AWS Native ETL Pipeline ==="

echo "1. Getting temporary AWS credentials from Lambda broker..."
CREDS_JSON=$(curl -sSf "$LAMBDA_URL")

export AWS_ACCESS_KEY_ID=$(echo "$CREDS_JSON" | python3 -c "import sys, json; print(json.load(sys.stdin)['AWS_ACCESS_KEY_ID'])")
export AWS_SECRET_ACCESS_KEY=$(echo "$CREDS_JSON" | python3 -c "import sys, json; print(json.load(sys.stdin)['AWS_SECRET_ACCESS_KEY'])")
export AWS_SESSION_TOKEN=$(echo "$CREDS_JSON" | python3 -c "import sys, json; print(json.load(sys.stdin)['AWS_SESSION_TOKEN'])")

FERNET_KEY=$(python3 -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())")
SECRET_KEY=$(python3 -c "import secrets; print(secrets.token_hex(32))")

cat <<EOF > .env
AWS_ACCESS_KEY_ID=$AWS_ACCESS_KEY_ID
AWS_SECRET_ACCESS_KEY=$AWS_SECRET_ACCESS_KEY
AWS_SESSION_TOKEN=$AWS_SESSION_TOKEN
AWS_DEFAULT_REGION=eu-north-1
AIRFLOW__WEBSERVER__SECRET_KEY=$SECRET_KEY
AIRFLOW__CORE__FERNET_KEY=$FERNET_KEY
EOF

echo "2. Setting permissions for Airflow directories..."
mkdir -p ./airflow/logs ./airflow/dags
chmod -R a+rwX ./airflow/logs ./airflow/dags 2>/dev/null || sudo chmod -R a+rwX ./airflow/logs ./airflow/dags

echo "3. Injecting fresh credentials into Superset dashboard_export.zip..."
python3 -c "
import zipfile, os, shutil

zip_path = 'superset/dashboard_export.zip'
target_entry = 'dashboard_export_20261105T103326/databases/AWS_Athena_Weather.yaml'
tmp_zip = zip_path + '.tmp'

yaml_content = f'''database_name: AWS Athena (Weather)
sqlalchemy_uri: awsathena+rest://@athena.eu-north-1.amazonaws.com/weather_dbt
cache_timeout: null
expose_in_sqllab: true
allow_run_async: false
allow_ctas: false
allow_cvas: false
allow_dml: false
allow_file_upload: false
extra:
  engine_params:
    connect_args:
      aws_access_key_id: {os.environ['AWS_ACCESS_KEY_ID']}
      aws_secret_access_key: {os.environ['AWS_SECRET_ACCESS_KEY']}
      aws_session_token: {os.environ['AWS_SESSION_TOKEN']}
      region_name: eu-north-1
      s3_staging_dir: s3://aws-native-weather-data/dbt-staging/
      work_group: primary
impersonate_user: false
configuration_method: sqlalchemy_form
uuid: f45025b1-996b-40b6-94eb-d74ec913e1a2
version: 1.0.0
'''

with zipfile.ZipFile(zip_path, 'r') as zin, zipfile.ZipFile(tmp_zip, 'w', zipfile.ZIP_DEFLATED) as zout:
    for item in zin.infolist():
        if item.filename != target_entry:
            zout.writestr(item, zin.read(item.filename))
    zout.writestr(target_entry, yaml_content)

shutil.move(tmp_zip, zip_path)
"

echo "4. Starting EC2 Kafka/dbt instance ($INSTANCE_ID) via ephemeral Airflow container..."
docker run --rm \
  -e AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
  -e AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
  -e AWS_SESSION_TOKEN="$AWS_SESSION_TOKEN" \
  -e AWS_DEFAULT_REGION="eu-north-1" \
  apache/airflow:2.11.2 \
  python -c "
import boto3
ec2 = boto3.client('ec2')
instance_id = '$INSTANCE_ID'
state = ec2.describe_instances(InstanceIds=[instance_id])['Reservations'][0]['Instances'][0]['State']['Name']
if state == 'running':
    print('   Instance is already running.')
else:
    print('   Starting EC2 instance...')
    ec2.start_instances(InstanceIds=[instance_id])
    ec2.get_waiter('instance_running').wait(InstanceIds=[instance_id])
    print('   Instance is now running.')
"

echo "5. Building and starting Superset + Airflow..."
docker compose up -d --build --force-recreate

echo -n "6. Waiting for Airflow DAG 'weather_pipeline' to complete"
MAX_WAIT=300
ELAPSED=0
DAG_SUCCESS=false

while [ $ELAPSED -lt $MAX_WAIT ]; do
    SUCCESS_COUNT=$(docker compose exec -T -e AIRFLOW__LOGGING__LOGGING_LEVEL=ERROR \
        airflow-webserver airflow dags list-runs -d weather_pipeline \
        --state success --output json 2>/dev/null | grep -c 'success' || true)
    if [ "$SUCCESS_COUNT" -gt 0 ]; then
        echo " OK!"
        DAG_SUCCESS=true
        break
    fi
    echo -n "."
    sleep 10
    ELAPSED=$((ELAPSED + 10))
done

echo "=================================================================="
if [ "$DAG_SUCCESS" = true ]; then
    echo "Pipeline is LIVE! Data is ready."
else
    echo "Warning: DAG did not complete within 5 minutes. Check Airflow UI."
fi
echo "Superset: http://localhost:8088 (admin / admin)"
echo "Airflow:  http://localhost:8080 (admin / admin)"
echo "=================================================================="
