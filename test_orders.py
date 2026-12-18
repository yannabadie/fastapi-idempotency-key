import asyncio
import os
import time

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, select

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
