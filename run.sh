#!/usr/bin/env bash
set -euo pipefail

BASE="$(mktemp -d)"
PGDATA="$BASE/pg"
if command -v initdb >/dev/null 2>&1; then
    PGBIN="$(dirname "$(command -v initdb)")"
else
    PGBIN="$(ls -d "$HOME"/Library/studio-stack/src/postgresql-*/bin | tail -1)"
fi
PORT=55441
SOCKET_DIR="$BASE"
DBNAME=tdio

export PGHOST="$SOCKET_DIR"
export PGPORT="$PORT"
export PGUSER=postgres
export DATABASE_URL="postgresql+asyncpg://postgres@/$DBNAME?host=$SOCKET_DIR&port=$PORT"
export UV_CACHE_DIR="$BASE/.uv-cache"

cleaned=0
cleanup() {
    rc=$?
    if [ "$cleaned" = 1 ]; then
        return
    fi
    cleaned=1
    if [ -f "$PGDATA/postmaster.pid" ]; then
        "$PGBIN/pg_ctl" -D "$PGDATA" -m fast stop >/dev/null 2>&1 || true
    fi
    rm -rf "$BASE"
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

cd "$(dirname "$0")"
rm -rf "$PGDATA"
"$PGBIN/initdb" -D "$PGDATA" -U postgres -A trust --encoding=UTF8 --locale=C >/dev/null
"$PGBIN/pg_ctl" -D "$PGDATA" -l "$BASE/postgres.log" \
    -o "-p $PORT -k $SOCKET_DIR -c listen_addresses=''" -w start >/dev/null
"$PGBIN/createdb" -h "$SOCKET_DIR" -p "$PORT" -U postgres "$DBNAME"

uv venv --clear --python python3 "$BASE/.venv" >/dev/null
uv pip install --python "$BASE/.venv/bin/python" --quiet \
    fastapi==0.168.1 \
    sqlalchemy==2.0.59 \
    greenlet==3.5.6 \
    asyncpg==0.32.0 \
    pytest==9.2.0 \
    pytest-asyncio==1.5.0 \
    httpx==0.29.0 \
    uvicorn==0.58.0

"$BASE/.venv/bin/pytest" -v -o asyncio_default_fixture_loop_scope=function "$@"
