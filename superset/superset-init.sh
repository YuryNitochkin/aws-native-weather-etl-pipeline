#!/bin/bash
set -e

echo "Upgrading DB..."
superset db upgrade

echo "Creating admin..."
superset fab create-admin \
    --username admin \
    --firstname Admin \
    --lastname User \
    --email admin@example.com \
    --password admin || true

echo "Initializing..."
superset init

echo "Importing Dashboards..."
superset import-dashboards -p /app/dashboard_export.zip -u admin || true

echo "Starting Superset..."
superset run -h 0.0.0.0 -p 8088 --with-threads