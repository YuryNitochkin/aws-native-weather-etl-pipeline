#!/usr/bin/env bash
set -eo pipefail

LAMBDA_URL="https://7v4f5ndm3k4ajcylsox4hpnakq0qwgdv.lambda-url.eu-north-1.on.aws/"
INSTANCE_ID="i-0679f007b3e66e884"

echo "Stopping and removing local Docker containers and volumes..."
docker compose down -v --rmi local --remove-orphans || true

echo "Getting temporary credentials to stop EC2 instance ($INSTANCE_ID)..."
CREDS_JSON=$(curl -sSf "$LAMBDA_URL")
AWS_ACCESS_KEY_ID=$(echo "$CREDS_JSON" | python3 -c "import sys, json; print(json.load(sys.stdin)['AWS_ACCESS_KEY_ID'])")
AWS_SECRET_ACCESS_KEY=$(echo "$CREDS_JSON" | python3 -c "import sys, json; print(json.load(sys.stdin)['AWS_SECRET_ACCESS_KEY'])")
AWS_SESSION_TOKEN=$(echo "$CREDS_JSON" | python3 -c "import sys, json; print(json.load(sys.stdin)['AWS_SESSION_TOKEN'])")

docker run --rm \
  -e AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
  -e AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
  -e AWS_SESSION_TOKEN="$AWS_SESSION_TOKEN" \
  -e AWS_DEFAULT_REGION="eu-north-1" \
  apache/airflow:2.11.2 \
  python -c "import boto3; boto3.client('ec2').stop_instances(InstanceIds=['$INSTANCE_ID'])"

echo "Cleanup complete. EC2 instance is stopping and local resources are removed."
