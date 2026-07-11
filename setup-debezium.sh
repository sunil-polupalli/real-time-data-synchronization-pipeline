#!/bin/bash

echo "Waiting for Kafka Connect to start..."
while ! curl -s -f http://localhost:8083/connectors > /dev/null; do
  echo "Kafka Connect not ready, waiting 5 seconds..."
  sleep 5
done

echo "Kafka Connect is ready. Registering Debezium connector..."

curl -X POST \
  -H "Accept:application/json" \
  -H "Content-Type:application/json" \
  http://localhost:8083/connectors -d '{
  "name": "products-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "user",
    "database.password": "password",
    "database.dbname": "products_db",
    "topic.prefix": "pg-server",
    "plugin.name": "pgoutput",
    "table.include.list": "public.products",
    "tombstones.on.delete": "true"
  }
}'

echo -e "\nDebezium connector registered."
