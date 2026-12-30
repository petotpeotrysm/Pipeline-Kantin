#!/bin/bash
# Akun dashboard hanya boleh membaca
clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery <<SQL
CREATE USER IF NOT EXISTS dashboard IDENTIFIED BY '${DASHBOARD_PASSWORD}';
GRANT SELECT ON kantin.* TO dashboard;
SQL
