import asyncio
import json
import os
import socket
import subprocess
import sys
import time

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient, HTTPError
from sqlalchemy import func, select, text

os.environ.setdefault(
    "DATABASE_URL",
    "postgresql+asyncpg://postgres@/tdio?host=/tmp/tdjudge&port=55441",
)

import app as app_module
from app import Base, IdempotencyKey, Order, Session, engine

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture(autouse=True)
async def fresh_db():
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
    yield
    await engine.dispose()


@pytest_asyncio.fixture
async def client():
    transport = ASGITransport(app=app_module.app, raise_app_exceptions=False)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


async def count(model) -> int:
    async with Session() as session:
        return await session.scalar(select(func.count()).select_from(model))


async def test_naive_retry_creates_two_orders(client):
    payload = {"item": "book", "qty": 1}
    headers = {"X-Customer": "alice"}
    first = await client.post("/naive/orders", json=payload, headers=headers)
    second = await client.post("/naive/orders", json=payload, headers=headers)
    assert first.status_code == second.status_code == 201
    assert first.json()["order_id"] != second.json()["order_id"]
    assert await count(Order) == 2
    assert await count(IdempotencyKey) == 0


async def test_ten_requests_at_once_create_one_order(client):
    payload = {"item": "book", "qty": 1}
    headers = {"X-Customer": "alice", "Idempotency-Key": "burst-1"}
    responses = await asyncio.gather(
        *[client.post("/orders", json=payload, headers=headers) for _ in range(10)]
    )
    assert [r.status_code for r in responses] == [201] * 10
    assert len({r.content for r in responses}) == 1
    assert await count(Order) == 1
    assert await count(IdempotencyKey) == 1


async def test_replay_returns_the_first_response(client):
    payload = {"item": "book", "qty": 2}
    headers = {"X-Customer": "alice", "Idempotency-Key": "replay-1"}
    first = await client.post("/orders", json=payload, headers=headers)
    second = await client.post("/orders", json={"qty": 2, "item": "book"}, headers=headers)
    assert first.status_code == 201
    assert second.status_code == first.status_code
    assert second.content == first.content
    assert await count(Order) == 1
    assert await count(IdempotencyKey) == 1


async def test_same_key_other_payload_is_422(client):
    headers = {"X-Customer": "alice", "Idempotency-Key": "conflict-1"}
    first = await client.post("/orders", json={"item": "book", "qty": 1}, headers=headers)
    other = await client.post("/orders", json={"item": "book", "qty": 2}, headers=headers)
    assert first.status_code == 201
    assert other.status_code == 422
    assert await count(Order) == 1
    replay = await client.post("/orders", json={"item": "book", "qty": 1}, headers=headers)
    assert replay.status_code == 201
    assert replay.json() == first.json()


async def test_missing_key_is_400(client):
    headers = {"X-Customer": "alice"}
    response = await client.post("/orders", json={"item": "book"}, headers=headers)
    assert response.status_code == 400
    blank = await client.post(
        "/orders", json={"item": "book"}, headers={**headers, "Idempotency-Key": ""}
    )
    assert blank.status_code == 400
    assert await count(Order) == 0
    assert await count(IdempotencyKey) == 0


async def test_crash_leaves_nothing_and_the_retry_works(client, monkeypatch):
    payload = {"item": "book", "qty": 1}
    headers = {"X-Customer": "alice", "Idempotency-Key": "crash-1"}

    async def boom(*args, **kwargs):
        raise RuntimeError("simulated crash after the order insert")

    monkeypatch.setattr(app_module, "save_response", boom)
    crashed = await client.post("/orders", json=payload, headers=headers)
    assert crashed.status_code == 500
    assert await count(Order) == 0
    assert await count(IdempotencyKey) == 0

    monkeypatch.undo()
    retry = await client.post("/orders", json=payload, headers=headers)
    assert retry.status_code == 201
    assert await count(Order) == 1
    assert await count(IdempotencyKey) == 1


async def test_same_key_from_two_customers_creates_two_orders(client):
    payload = {"item": "book", "qty": 1}
    key = "shared-1"
    alice = await client.post(
        "/orders", json=payload, headers={"X-Customer": "alice", "Idempotency-Key": key}
    )
    bob = await client.post(
        "/orders", json=payload, headers={"X-Customer": "bob", "Idempotency-Key": key}
    )
    assert alice.status_code == bob.status_code == 201
    assert alice.json()["customer"] == "alice"
    assert bob.json()["customer"] == "bob"
    assert alice.json()["order_id"] != bob.json()["order_id"]
    bob_replay = await client.post(
        "/orders", json=payload, headers={"X-Customer": "bob", "Idempotency-Key": key}
    )
    assert bob_replay.json() == bob.json()
    assert await count(Order) == 2
    assert await count(IdempotencyKey) == 2


async def test_duplicates_wait_for_a_slow_first_request(client, monkeypatch):
    headers = {"X-Customer": "alice", "Idempotency-Key": "slow-1"}
    real, runs = app_module.save_response, []

    async def slow(*args):
        runs.append(1)
        await asyncio.sleep(0.5)
        await real(*args)

    monkeypatch.setattr(app_module, "save_response", slow)
    start = time.perf_counter()
    responses = await asyncio.gather(
        *[client.post("/orders", json={"item": "book"}, headers=headers) for _ in range(10)]
    )
    assert 0.5 <= time.perf_counter() - start < 1.5
    assert len(runs) == 1
    assert len({(r.status_code, r.content) for r in responses}) == 1
    assert await count(Order) == 1


async def test_first_request_dies_while_duplicates_wait(client, monkeypatch):
    headers = {"X-Customer": "alice", "Idempotency-Key": "crash-2"}
    real, runs = app_module.save_response, []

    async def first_dies(*args):
        runs.append(1)
        attempt = len(runs)
        await asyncio.sleep(0.3)
        if attempt == 1:
            raise RuntimeError("worker killed")
        await real(*args)

    monkeypatch.setattr(app_module, "save_response", first_dies)
    responses = await asyncio.gather(
        *[client.post("/orders", json={"item": "book"}, headers=headers) for _ in range(10)]
    )
    assert sorted(r.status_code for r in responses) == [201] * 9 + [500]
    assert await count(Order) == 1


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


async def start_server() -> tuple[subprocess.Popen, str]:
    port = free_port()
    base_url = f"http://127.0.0.1:{port}"
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "app:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--log-level",
            "warning",
        ],
        env=os.environ.copy(),
        cwd=os.path.dirname(os.path.abspath(__file__)),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    deadline = time.monotonic() + 15
    async with AsyncClient() as probe:
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise AssertionError(f"server exited early with {proc.returncode}")
            try:
                response = await probe.get(f"{base_url}/openapi.json", timeout=0.5)
                if response.status_code == 200:
                    return proc, base_url
            except HTTPError:
                pass
            await asyncio.sleep(0.02)
    proc.kill()
    proc.wait()
    raise AssertionError("server did not start")


async def wait_for_blocked_order_insert(probe, timeout=15) -> int:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = await probe.execute(
            text(
                """
                SELECT l.pid FROM pg_locks l
                JOIN pg_class c ON c.oid = l.relation
                WHERE l.locktype = 'relation'
                  AND NOT l.granted
                  AND c.relname = 'orders'
                LIMIT 1
                """
            )
        )
        pid = result.scalar_one_or_none()
        if pid is not None:
            return pid
        await asyncio.sleep(0.02)
    raise AssertionError("request never blocked on the orders table lock")


async def wait_until_backend_gone(probe, pid, timeout=15) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = await probe.execute(
            text("SELECT count(*) FROM pg_stat_activity WHERE pid = :pid"),
            {"pid": pid},
        )
        if result.scalar_one() == 0:
            return
        await asyncio.sleep(0.02)
    raise AssertionError("killed server's backend did not exit")


async def test_sigkill_mid_transaction_rolls_back_and_retry_succeeds():
    payload = {"item": "book", "qty": 1}
    headers = {"X-Customer": "alice", "Idempotency-Key": "sigkill-1"}

    first_server, first_url = await start_server()
    second_server = None
    pending = None
    lock_conn = await engine.connect()
    client = AsyncClient(base_url=first_url, timeout=30)
    try:
        await lock_conn.execute(text("LOCK TABLE orders IN SHARE MODE"))
        pending = asyncio.create_task(client.post("/orders", json=payload, headers=headers))
        async with engine.connect() as probe:
            blocked_pid = await wait_for_blocked_order_insert(probe)
            key_locks = await probe.scalar(
                text(
                    """
                    SELECT count(*) FROM pg_locks l
                    JOIN pg_class c ON c.oid = l.relation
                    WHERE l.pid = :pid
                      AND l.locktype = 'relation'
                      AND l.mode = 'RowExclusiveLock'
                      AND l.granted
                      AND c.relname = 'idempotency_keys'
                    """
                ),
                {"pid": blocked_pid},
            )
        assert key_locks == 1

        first_server.kill()
        assert first_server.wait(timeout=10) == -9
        with pytest.raises(HTTPError):
            await asyncio.wait_for(pending, timeout=10)

        await lock_conn.close()
        async with engine.connect() as probe:
            await wait_until_backend_gone(probe, blocked_pid)
        assert await count(Order) == 0
        assert await count(IdempotencyKey) == 0

        await client.aclose()

        second_server, second_url = await start_server()
        async with AsyncClient(base_url=second_url, timeout=10) as retry_client:
            retry = await retry_client.post("/orders", json=payload, headers=headers)
        assert retry.status_code == 201

        async with Session() as session:
            orders = (
                await session.execute(select(Order).where(Order.customer == "alice"))
            ).scalars().all()
            keys = (
                await session.execute(
                    select(IdempotencyKey).where(
                        IdempotencyKey.customer == "alice",
                        IdempotencyKey.key == "sigkill-1",
                    )
                )
            ).scalars().all()
        assert await count(Order) == 1
        assert len(orders) == 1
        assert len(keys) == 1
        assert keys[0].status == 201
        assert keys[0].body is not None
        stored = json.loads(keys[0].body)
        assert stored == retry.json()
        assert stored["order_id"] == orders[0].id
    finally:
        if first_server.poll() is None:
            first_server.kill()
            first_server.wait(timeout=10)
        if second_server is not None and second_server.poll() is None:
            second_server.kill()
            second_server.wait(timeout=10)
        if pending is not None:
            if not pending.done():
                pending.cancel()
            try:
                await pending
            except BaseException:
                pass
        if not lock_conn.closed:
            await lock_conn.close()
        if not client.is_closed:
            await client.aclose()
