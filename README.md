# FastAPI idempotency sample

A small FastAPI + PostgreSQL sample where `POST /orders` accepts an `Idempotency-Key` header so retries of the same request create one order and return the first response, all inside one database transaction.

`POST /orders` only creates an order row. It charges nothing and uses no payment provider.

## Run

Requires Python 3.14 and PostgreSQL 18 or newer, plus `uv`. Tested with Python 3.14.8 and PostgreSQL 18.6 locally, and PostgreSQL 18 and 19 in CI. The script creates a temporary PostgreSQL cluster and virtual environment, runs the tests, then removes both.

Set `PGBIN` to the PostgreSQL bin directory if `initdb` is not on `PATH` (for example, `PGBIN=/path/to/postgres/bin ./run.sh`).

```sh
./run.sh
```

## Tests

- `test_naive_retry_creates_two_orders`: retrying the naively implemented endpoint creates two orders.
- `test_ten_requests_at_once_create_one_order`: ten simultaneous requests with the same key create one order and ten identical 201 responses.
- `test_replay_returns_the_first_response`: replaying the same key and payload returns the first 201 response byte for byte.
- `test_same_key_other_payload_is_422`: reusing a key with a different payload returns 422 and creates no second order.
- `test_missing_key_is_400`: a missing or blank `Idempotency-Key` header returns 400.
- `test_crash_leaves_nothing_and_the_retry_works`: a simulated exception mid-handler rolls back the transaction, and the retry succeeds.
- `test_same_key_from_two_customers_creates_two_orders`: keys are scoped per customer, so two customers can use the same key.
- `test_duplicates_wait_for_a_slow_first_request`: concurrent duplicates wait for the first request instead of creating new orders.
- `test_first_request_dies_while_duplicates_wait`: the first attempt fails while nine duplicates wait; one duplicate takes over and creates the single order.
- `test_sigkill_mid_transaction_rolls_back_and_retry_succeeds`: a real `SIGKILL` of the uvicorn process mid-transaction rolls the transaction back, and a second server accepts the retry and creates exactly one order.
