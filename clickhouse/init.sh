#!/bin/bash
# Wait for ClickHouse to be ready then run all schema files
set -e
echo "Waiting for ClickHouse..."
until clickhouse-client --host localhost --query "SELECT 1" 2>/dev/null; do sleep 2; done
echo "ClickHouse ready. Running schemas..."
for f in /docker-entrypoint-initdb.d/*.sql; do
  echo "Running $f"
  clickhouse-client --host localhost --multiquery < "$f"
done
echo "Schemas applied."
