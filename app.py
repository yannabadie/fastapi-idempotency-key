import hashlib
import json
import os
from typing import Annotated

from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse, Response
from sqlalchemy import Integer, String, Text
from sqlalchemy.dialects.postgresql import JSONB, insert
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

DATABASE_URL = os.environ["DATABASE_URL"]
engine = create_async_engine(DATABASE_URL, pool_size=10, max_overflow=0)
Session = async_sessionmaker(engine, expire_on_commit=False)
app = FastAPI()

class Base(DeclarativeBase):
    pass

class Order(Base):
    __tablename__ = "orders"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    customer: Mapped[str] = mapped_column(String, nullable=False)
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False)

class IdempotencyKey(Base):
    __tablename__ = "idempotency_keys"
    customer: Mapped[str] = mapped_column(String, primary_key=True)
    key: Mapped[str] = mapped_column(String, primary_key=True)
    digest: Mapped[str] = mapped_column(String, nullable=False)
    status: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    body: Mapped[str | None] = mapped_column(Text)  # not JSONB, which reorders the keys

def payload_digest(payload: dict) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode()).hexdigest()

async def save_response(session, row: IdempotencyKey, status: int, body: str) -> None:
    row.status = status
    row.body = body
    await session.flush()


@app.post("/naive/orders")
async def naive_order(
    request: Request,
    x_customer: Annotated[str | None, Header(alias="X-Customer")] = None,
):
    payload = await request.json()
    async with Session() as session:
        async with session.begin():
            order = Order(customer=x_customer or "anonymous", payload=payload)
            session.add(order)
            await session.flush()
            body = {"order_id": order.id, "customer": order.customer, "payload": payload}
    return JSONResponse(body, status_code=201)


@app.post("/orders")
async def create_order(
    request: Request,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
    x_customer: Annotated[str | None, Header(alias="X-Customer")] = None,
):
    if not idempotency_key:
        return JSONResponse({"detail": "Idempotency-Key header is required"}, status_code=400)
    if not x_customer:
        return JSONResponse({"detail": "X-Customer header is required"}, status_code=400)
    payload = await request.json()
    digest = payload_digest(payload)
    async with Session() as session:
        async with session.begin():
            inserted = await session.execute(
                insert(IdempotencyKey)
                .values(customer=x_customer, key=idempotency_key, digest=digest, status=0)
                .on_conflict_do_nothing(index_elements=["customer", "key"])
                .returning(IdempotencyKey.key)
            )
            if inserted.scalar_one_or_none() is None:
                row = await session.get(IdempotencyKey, (x_customer, idempotency_key))
                if row.digest != digest:
                    return JSONResponse(
                        status_code=422,
                        content={"detail": "Idempotency-Key reused with another payload"},
                    )
                return Response(row.body, status_code=row.status, media_type="application/json")
            order = Order(customer=x_customer, payload=payload)
            session.add(order)
            await session.flush()
            body = {"order_id": order.id, "customer": x_customer, "payload": payload}
            answer = JSONResponse(body, status_code=201)
            row = await session.get(IdempotencyKey, (x_customer, idempotency_key))
            await save_response(session, row, answer.status_code, answer.body.decode())
    return answer
