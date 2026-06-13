#!/bin/bash
set -e

echo "Initializing Superset..."

# Run database migrations
superset db upgrade

# Create admin user (ignore error if user already exists)
superset fab create-admin \
  --username admin \
  --firstname PowerConnect \
  --lastname Admin \
  --email admin@powerconnect.tz \
  --password admin || echo "Admin user already exists — skipping creation."

# Initialize Superset roles and permissions
superset init

echo ""
echo "Superset initialized. Access at http://localhost:8088"
echo "Login: admin / admin"
echo ""
echo "To connect ClickHouse:"
echo "  Database URI: clickhousedb+connect://default:@clickhouse:8123/powerconnect"
echo "  Install driver: pip install clickhouse-connect"
