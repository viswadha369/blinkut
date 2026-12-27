# Blinkut Flash Sale

Runnable reference implementation. Python 3.12, FastAPI, PostgreSQL, Redis, RabbitMQ. Docker Compose required.

## Run

```sh
docker compose up --build -d
# Open http://localhost:8000/docs (OpenAPI at /openapi.json)
# Prometheus: http://localhost:9090
```

The compose deployment enables the evaluation hook and test webhook secret. **Do not expose this configuration to the public internet.** Disable EVAL_ENABLED outside evaluation and use a managed secret, TLS, authenticated service identities and network isolation. The test hook is intentionally unauthenticated when enabled.

## API

- `POST /api/eval/setup`: `{"store_id":"s1","product_id":"p1","stock":100,"users":10}` returns `{"users":[{"id":"...","token":"..."}]}`. Use a fresh store/product pair for each run; existing pairs return 409. Enable via `EVAL_ENABLED=true`.
- `GET /api/stores/{storeId}/products`: cached read model; availability is indicative, not a guarantee.
- `POST /api/cart/reserve`: Bearer token from setup, JSON `{"store_id":"s1","product_id":"p1","qty":1}` returns reservation_id. 409 sold out; 429 with Retry-After when admission limit exceeded.
- `POST /api/checkout`: Bearer token, `Idempotency-Key` header, JSON `{"reservation_id":"..."}` returns id and status. Same key and payload returns same order; conflicting reuse returns 409.
- `GET /api/orders/{id}`: Bearer token, owner only; status PENDING, CONFIRMED, FAILED or EXPIRED.
- `POST /api/payments/webhook`: raw JSON `{"order_id":"...","status":"SUCCEEDED"}` or FAILED. Header `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, t + '.' + raw body)>`. Five-minute timestamp tolerance. Evaluation secret `whsec_aiopen_r2_test`.
- `GET /metrics`: Prometheus metrics.

## Architecture and consistency

API process exposes catalog, inventory and checkout modules; worker process runs the outbox relay, catalog projection, payment mock, notification consumer and expiry sweeper. These are logical service boundaries in a shared deployment, not independently deployed microservices. PostgreSQL is authoritative; Redis is not an inventory authority. For production split into separately deployed services with separate databases and authenticated service APIs, and implement a distributed saga instead of relying on shared transactions.

Reservation uses a conditional atomic UPDATE with `available >= qty` and inserts the hold and outbox event in the same transaction. PostgreSQL serializes competing updates on the same row. Confirmation locks the reservation; expiry uses row locks with SKIP LOCKED. Only HELD reservations can be released or confirmed. TTL is 60 seconds. Confirmation does not decrement stock twice. Payment failure releases stock. A late successful payment is marked for refund when received before the order is finalized; late success after expiry requires additional reconciliation (see limitations).

Checkout creates an order and PaymentRequested event atomically. Unique constraints protect user/idempotency key and reservation. A mock payment consumer posts a signed webhook after a delay; duplicate deliveries use a stable outcome. Webhook locks the reservation and order and applies one terminal transition. Outbox rows are published with broker confirms; crash after publish can cause duplicates. Catalog and notification consumers deduplicate using inbox records in the same transaction as their database effects. StockChanged carries a monotonically increasing per-product version; the projection ignores older versions, tolerating out-of-order delivery. Redis cache is invalidated after projection commit, including on redelivery, with a two-second TTL as a fallback. Event history remains in outbox for replay: set published=false for selected events to republish (inbox deduplication must be reset for a projection rebuild).

Event envelope and all payloads: `events.schema.json`. Events: StockChanged, PaymentRequested, OrderFinalized, RefundRequested. Correlation ID propagates from HTTP to events and payment webhook.

## Load test

Install k6, then:

```sh
k6 run -e BASE_URL=http://localhost:8000 -e VUS=50 -e STOCK=100 -e ATTEMPTS=300 load.js
```

The script creates a fresh product and tests concurrent reservations, reporting k6 request rate, p95, HTTP errors and accepted reservations. `results.json` contains the measured metrics and calculated oversell. 409 and 429 are expected outcomes but k6's default HTTP failure rate includes them; use the checks for expected responses. The summary calculates oversell from accepted reservations in this short run (TTL must not elapse). Run `docker compose exec -T db psql -U postgres -d blinkut < verify.sql` for additional checks. No benchmark results are claimed without running the deployment.

## Operations and limitations

- Per-product Redis fixed-window admission control returns 429 with Retry-After; this is a lightweight virtual waiting room, not a FIFO queue. Redis failure fails closed for reservations, catalog reads bypass Redis.
- `RESERVE_RPS` controls admission; `PAYMENT_DELAY` and `FAIL_PERCENT` configure mock payment outcomes. Default 500 requests/sec per product, 5% failure.
- Prometheus scrapes HTTP request counts and latency histograms. Example queries: `sum(rate(blinkut_requests_total[1m]))`, `histogram_quantile(0.95,sum by(le)(rate(blinkut_latency_seconds_bucket[1m])))`.
- Worker restart recovers unacked messages; repeated failures currently retry indefinitely. No DLQ, AI copilot, Grafana dashboard, full late-payment refund reconciliation or production payment provider included. These are remaining work for full M3/M7 and G2 evaluation. No real external notification is sent: notification worker persists a notification record.
- Database connections are opened per request; pooling, partitioning hot keys, multi-region resilience and dedicated services are needed for production scale. No claim of 3,000 RPS without measurement.
- For a public deployment, create a new public GitHub repository after brief unlock, commit this code, configure secrets and deploy. This archive is not itself a public GitHub repository.
