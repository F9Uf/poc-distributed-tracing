# poc-distributed-tracing

A small order-placement system instrumented end to end with OpenTelemetry. One request fans out over HTTP to two services, publishes an event to Kafka, and is consumed and written to Postgres. All of it lands in **one trace** that you read in OpenSearch Dashboards (Observability -> Trace Analytics), next to the logs of the same trace.

## Architecture

```mermaid
flowchart LR
  C[client / make scenarios] -->|POST /orders| O[order-service :8080]
  O -->|HTTP reserve / release| I[inventory-service :8081]
  O -->|HTTP charge, 2s deadline| P[payment-service :8082]
  O -->|order.events| K[(Kafka)]
  K --> OC[order-consumer]
  OC -->|permanent error or 3 failed attempts| D[(order.events.dlq)]
  OC -->|INSERT orders, order_events| PG[(Postgres)]
  O & I & P & OC -->|OTLP gRPC: traces + logs| OT[otel-collector]
  OT --> DP[Data Prepper] --> OS[(OpenSearch)] --> OD[OpenSearch Dashboards]
```

Trace context travels in the W3C `traceparent` HTTP header and in the Kafka message headers, so the consumer's spans join the trace that started at `POST /orders`.

## Prerequisites

Docker with Compose v2, `make`, `curl`, `jq`. Around 4 GB of free memory for the stack. Go is only needed for `make test` (go.mod says 1.25; the Dockerfile builds with `golang:1.25.14`).

## Quick start

```sh
make up          # build and start everything, wait until healthy
make scenarios   # fire the 6 scenarios, print each trace_id
make verify      # fire them again and assert spans, logs and Postgres rows per trace_id
make down        # stop and delete volumes
```

| What | URL (default host port) | Override |
|---|---|---|
| order-service | http://localhost:8080 | `ORDER_SERVICE_PORT` |
| inventory-service | http://localhost:8081 | `INVENTORY_SERVICE_PORT` |
| payment-service | http://localhost:8082 | `PAYMENT_SERVICE_PORT` |
| OpenSearch Dashboards | http://localhost:5601 | `DASHBOARDS_PORT` |
| Kafka UI | http://localhost:8090 | `KAFKA_UI_PORT` |
| OpenSearch API | http://localhost:9200 | `OPENSEARCH_PORT` |
| Postgres (user/password/db: orders) | localhost:5432 | `POSTGRES_PORT` |
| Kafka (from the host) | localhost:9094 | `KAFKA_PORT` |

Use the same env vars for `make up`, `make scenarios` and `make verify`; the scripts read them too. `BASE_URL` and `OPENSEARCH_URL` override the URLs outright. To run a second copy side by side also set `COMPOSE_PROJECT_NAME`.

`make verify` needs `curl`, `jq` and `docker compose` (it runs `psql` inside the postgres container; set `PSQL_CMD` to use another psql). Knobs: `VERIFY_TIMEOUT` (seconds to wait for ingestion, default 300) and `VERIFY_INTERVAL` (poll gap, default 3). Spans take from seconds to a couple of minutes to appear in OpenSearch (collector batching plus Data Prepper), so it polls each scenario until its expectations hold instead of sleeping. On failure it names the scenario, trace_id and the missing span, service, log or Postgres row, and exits non-zero. `make test-scripts` runs the assertion helpers against recorded span fixtures; `make test` runs the Go tests.

### Postman

`postman/scenarios.postman_collection.json` fires the same six requests and asserts the HTTP status and that a `trace_id` came back. Run it with the Postman CLI: `make postman`, or `postman collection run postman/scenarios.postman_collection.json --env-var base_url=http://localhost:8080`.

## The six scenarios

| Scenario | Request | HTTP |
|---|---|---|
| happy | `SKU-001`, qty 1, amount 50 | 201 |
| out_of_stock | `SKU-RARE` (stock 1), qty 2 | 409 |
| declined | amount 20000 (limit is 10000) | 402 |
| timeout | customer `cust-slow` (payment takes 5s, client deadline 2s) | 504 |
| poison | customer `cust-poison` (a DB constraint makes the insert permanently fail) | 201 |
| flaky | customer `cust-flaky` (first 2 saves fail transiently) | 201 |

poison and flaky fail only in the consumer, after the HTTP response, which is why the API still answers 201.

The flaky failure injection is a demo switch, off by default in the code: the consumer only injects failures when `FLAKY_CUSTOMER_ID` is set (compose.yaml sets it to `cust-flaky` for `order-consumer`). Remove it there and the flaky scenario saves on the first attempt.

## Reading a trace in OpenSearch Dashboards

1. Open http://localhost:5601 -> **Observability -> Trace Analytics -> Traces**.
2. Paste the `trace_id` printed by `make scenarios` into the search box (or filter by `traceId`) and open the trace to see the waterfall; error spans are red. The **Services** view shows the service map.
3. For logs, open **Discover**, pick the saved search **Trace-correlated logs** (index pattern `otel-logs*`) and filter `traceId:<id>`. Each log line carries the trace and span id it was written in.

The **Services** view lists the four services and draws the service map (order-service calls inventory-service and payment-service, and publishes to order-consumer through Kafka). The map and table fill in about 3 minutes after the first requests, so they can look empty at first.

![Service map: order-service connected to inventory-service, payment-service and order-consumer](docs/images/service-map.png)

The **Traces** view lists spans for the selected time range (default: last 5 minutes). Error spans show `Yes` in the Errors column.

![Traces list in Trace Analytics](docs/images/traces-list.png)

What to look for per scenario (span names as emitted):

- **happy**: every layer of every service is a span, so the waterfall reads handler -> service -> adapter -> transport:

  ```
  POST /orders                         order-service   (Echo handler)
    place order                                        (order.Service)
      httpinventory.Reserve                            (driven adapter)
        HTTP POST                                      (otelhttp client)
          POST /inventory/reserve      inventory-service (handler)
            reserve stock                              (inventory.Service)
              memstock.Take                            (repository)
      httppayment.Charge
        HTTP POST
          POST /payments/charge        payment-service
            charge payment                             (payment.Service)
      kafkaevents.PublishOrderEvent
        send order.events                              (PRODUCER)
          process order.events         order-consumer  (CONSUMER)
            attempt 1                                  (retry handler)
              handle order event                       (consumer.Service)
                postgres.Save                          (repository)
                  pool.acquire, BEGIN, INSERT, COMMIT  (otelpgx)
  ```

  Four services, one trace. Domain services get a `trace.Tracer` injected; adapters use the global provider (overridable with `WithTracerProvider` in tests). Failing layers end with Error status, so on an error path the red spans show how deep the failure went.

  ![Happy-path trace waterfall: one trace across order-service, inventory-service, payment-service and order-consumer](docs/images/trace-happy.png)

- **out_of_stock**: `POST /inventory/reserve` is an error (409) and so is `place order`; no payment call. `send order.events` still happens (an `order.failed` event) and the consumer stores a `FAILED` row.
- **declined**: `POST /payments/charge` is an error (402), followed by `compensate order` -> `POST /inventory/release` (the compensating call), then the `order.failed` publish.
- **timeout**: the order-service `HTTP POST` client span to payment is an error with `error.type = context.deadlineExceededError` after 2s; the payment server span also ends in error once the caller hangs up. Then `compensate order` / release and the `order.failed` publish. `POST /orders` returns 504.
- **poison**: `process order.events` and `attempt 1` are errors (the `INSERT` fails, then `ROLLBACK`). There are no further attempts because the error is classified permanent; a `send order.events.dlq` PRODUCER span in the same trace carries the dead letter. No row is written to `orders`. Inspect the DLQ message and its `dlq.*` headers in Kafka UI, topic `order.events.dlq`.

  ![Poison trace waterfall: the API returned 201, but process order.events and attempt 1 are errors in order-consumer](docs/images/trace-poison.png)

- **flaky**: sibling spans `attempt 1` and `attempt 2` (errors) and `attempt 3` (ok) under `process order.events`, with visible gaps of 200 ms and 400 ms, then the Postgres inserts.

Postgres rows carry the trace id: `docker compose exec postgres psql -U orders -d orders -c "select id,status,trace_id from orders order by created_at desc limit 10"`.

## Design notes

**Parent/child instead of span links.** The OpenTelemetry messaging conventions prefer that an asynchronous consumer start its own trace and *link* to the producer span. Here the consumer span is a **child** of the producer span instead, because OpenSearch Trace Analytics renders only the parent/child tree and does not draw links; with links the consumer half would appear as a separate, unconnected trace. The cost: the trace duration includes consumer queueing time, and under consumer lag one trace can stay open for minutes.

**Sampling.** The services use `AlwaysSample` (100 %) so every demo request is traced and `make verify` can rely on it. In production use a parent-based ratio sampler, for example `sdktrace.ParentBased(sdktrace.TraceIDRatioBased(0.05))` (or `OTEL_TRACES_SAMPLER=parentbased_traceidratio` with `OTEL_TRACES_SAMPLER_ARG=0.05`): the root service decides and every downstream service, including the Kafka consumer, follows the propagated decision so traces stay whole. To keep every error or slow trace, add tail sampling in the collector. (The services currently hard-code AlwaysSample; the env vars above are the recommendation, not wired in.)

## Deviations and notes

- Retry backoff: 3 attempts means only two waits, 200 ms and 400 ms. The 800 ms in the spec would only be waited before a 4th attempt; the third failure goes straight to the DLQ.
- `SKU-RARE` stock is 1 and held in memory, so qty 2 is always out of stock; `SKU-001` has 1000 units, enough for repeated runs until the inventory service restarts.
- Go: go.mod and the Docker build use Go 1.25 as in the spec; a newer local toolchain works, and `GOTOOLCHAIN=local` stops Go from downloading another one.
- Libraries confirmed at build time: Echo **v5** (`github.com/labstack/echo/v5` v5.4.7) with the OpenTelemetry Echo middleware `github.com/labstack/echo-otel/v5` v5.0.0 (`echootel.NewMiddlewareWithConfig`); outgoing HTTP uses `otelhttp` v0.71.0 and OpenTelemetry Go v1.46.0.
- Dashboards saved objects (index patterns `otel-v1-apm-span-*` and `otel-logs*`, and the saved search "Trace-correlated logs") are imported by the one-shot `dashboards-init` compose service, so plain `docker compose up -d` provisions them as well as `make up`. The import is idempotent (`overwrite=true`). `make up` runs it explicitly after `--wait` only because `compose up --wait` treats any exited container as a failure, and so that a failed import fails the target.
- Trace Analytics menu names can differ slightly between OpenSearch Dashboards releases (3.10 here).
