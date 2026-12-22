#!/usr/bin/env bash
# Run tests/integration/test_real_databases.py against throwaway servers in Docker.
# Usage: scripts/test-databases.sh [postgres|mysql|mariadb|mssql|oracle|clickhouse ...]   (default: all of them)
set -euo pipefail
cd "$(dirname "$0")/.."

password=Passw0rd_x # of servers that listen on this machine only and are gone afterwards
engines=("$@")
[ ${#engines[@]} -gt 0 ] || engines=(postgres mysql mariadb mssql oracle clickhouse)

containers=()
stop() { [ ${#containers[@]} -eq 0 ] || docker stop -t 1 "${containers[@]}" >/dev/null; }
trap stop EXIT

start() { # port inside the container, then the arguments of docker run
  local port=$1 id
  shift
  id=$(docker run -d --rm -p "127.0.0.1::$port" "$@")
  containers+=("$id")
  address=$(docker port "$id" "$port/tcp" | head -n 1)
}

status=0
for engine in "${engines[@]}"; do
  case $engine in
    postgres)
      start 5432 -e POSTGRES_PASSWORD=$password postgres:16
      variable=DDLH_POSTGRES_URL url=postgresql://postgres:$password@$address/postgres extra=postgres tests=postgres ;;
    mysql)
      start 3306 -e MYSQL_ROOT_PASSWORD=$password mysql:8.4
      variable=DDLH_MYSQL_URL url=mysql://root:$password@$address extra=mysql tests=mysql ;;
    mariadb)
      start 3306 -e MARIADB_ROOT_PASSWORD=$password mariadb:11.4
      variable=DDLH_MYSQL_URL url=mariadb://root:$password@$address extra=mysql tests=mysql ;;
    mssql)
      start 1433 -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD=$password mcr.microsoft.com/mssql/server:2022-latest
      variable=DDLH_MSSQL_URL url=mssql://sa:$password@$address/master extra=mssql tests=mssql ;;
    oracle)
      start 1521 -e ORACLE_PASSWORD=$password gvenzl/oracle-free:23-slim
      variable=DDLH_ORACLE_URL url=oracle://system:$password@$address/FREEPDB1 extra=oracle tests=oracle ;;
    clickhouse)
      start 8123 -e CLICKHOUSE_PASSWORD=$password clickhouse/clickhouse-server:25.8
      variable=DDLH_CLICKHOUSE_URL url=clickhouse://default:$password@$address extra=clickhouse tests=clickhouse ;;
    *) echo "unknown engine: $engine" >&2; exit 2 ;;
  esac
  echo "== $engine"
  # A skipped test would look like a passed one, so the variable is required here.
  env "$variable=$url" DDLH_REQUIRE_SERVER=1 uv run --isolated --locked --extra "$extra" \
    pytest --no-cov -p no:cacheprovider tests/integration/test_real_databases.py -k "$tests" || status=1
done
exit $status
