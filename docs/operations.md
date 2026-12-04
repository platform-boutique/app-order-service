# Operations

## Health

- `grpc.health.v1.Health/Check` on the gRPC port (`8085`), for the empty service name and for `hipstershop.orders.OrderService`.
- `NOT_SERVING` from start until the migrations are done, and again whenever the Postgres ping fails (checked every 5 s). While not ready the handlers answer `UNAVAILABLE`.
- Kafka is never part of the health: a broker that is down or slow changes nothing about `SERVING`.
- Container probe: `/app/order-service healthcheck` calls the local health service (`127.0.0.1:$PORT`) and exits 0 only on `SERVING` (Docker `HEALTHCHECK`, interval 5 s, start period 10 s).

```bash
grpcurl -plaintext localhost:8085 grpc.health.v1.Health/Check
```

## Shutdown

SIGTERM or SIGINT:

1. health goes `NOT_SERVING` so probes fail first;
2. `GracefulStop` and the Kafka consumer (finish and commit the record it is handling, handle no further record, leave the group) run in parallel and get 5 s together; what is still running after that is cut off (`Stop`; the consumer's last record is then redelivered and recognised as a duplicate);
3. the pool is closed, waiting at most 1 s for connections that are still checked out;
4. telemetry and profiles are flushed and the metrics server is shut down, capped at 3 s, exit 0.

The budgets add up to 9 s inside the 10 s of CODE-04 (`cmd/server/shutdown.go`); a watchdog started at the signal ends the process with exit 1 after 10 s if anything else hangs. Unit-tested with a fake clock (a gRPC call, a consumer and a pool that never finish are each abandoned at their budget, the watchdog fires at 10 s). Measured with the image on 2026-12-04, exit code 0 each time: `docker stop` took 0.4 to 0.7 s against the secured local broker (also while it refused the password or its certificate was not trusted) and 3.4 s with an OTLP endpoint whose host name does not resolve (the flush is abandoned after 3 s). Not measured: a blackholed OTLP address or a stuck consumer with the image.

## Scaling and replicas

- Postgres is the only state. Several replicas are possible in principle: migrations take goose's advisory lock, `CreateOrder` / `ConfirmOrder` / `ClaimOrders` are safe under concurrency (tests cover racing calls), Kafka consumers share the group `order-service`.
- The computed status uses the clock of the replica that answers: skewed clocks give slightly different stages.
- Running more than one replica was not tested.
- Resource use in the local stack: `mem_limit: 128m` for the service (workspace `local/compose.yaml`).

## Failure behaviour

| Failure | Behaviour |
|---|---|
| Postgres down at start | server listens, health `NOT_SERVING`, migration retried every 2 s |
| Postgres goes away while running | health `NOT_SERVING` within about 5 s, handlers answer `UNAVAILABLE`, `SERVING` again after it returns |
| Kafka down | consumer logs a warning every few seconds; gRPC and health unaffected |
| Topic `[KAFKA_TOPIC_PREFIX]orders.placed` missing | not created by the service; one info line `waiting for topic`, a warning about once a minute, asked again every 2 s; consumed from the start once it exists. gRPC and health unaffected |
| Wrong password, wrong CA, wrong protocol, missing ACL | warning `kafka poll failed (N in a row)` that starts with what to check, retried with backoff up to 30 s; gRPC and health unaffected |
| Database slow or hanging | every call is cut off after `REQUEST_TIMEOUT` (5 s) and answered `DEADLINE_EXCEEDED` |
| Poison record with a permanent database error | retried forever by design; later records wait; the warn log shows the attempt count |
| Handler panic | turned into `INTERNAL` by a recovery interceptor; the process keeps running |
| Collector unreachable | telemetry export fails in the background, `opentelemetry error` warnings (one per kind and minute); start-up does not depend on it |

## Runbook

| Symptom | Check |
|---|---|
| Health stays `NOT_SERVING` | logs for `database not ready (attempt N)`: wrong `DATABASE_URL`, network, credentials |
| Order stays `PENDING` | did checkout reach `ConfirmOrder`? with Kafka on, look for `order_service_kafka_events_skipped_total{reason}` and the consumer lag gauge |
| Status looks wrong | the offsets (`ORDER_*_AFTER`) printed at start-up in the log line `status stages after confirmation` |
| Process exits at start | `DATABASE_URL is not set`, an invalid `ORDER_*_AFTER` combination (must satisfy `0 < processing < shipped < delivered`), an invalid `KAFKA_TOPIC_PREFIX`, or `KAFKA_SECURITY_PROTOCOL` / `KAFKA_SASL_*` / `KAFKA_SSL_CA_FILE` values that do not fit together |
| `waiting for topic` does not end | the topic is not declared, or `KAFKA_TOPIC_PREFIX` differs from checkout's |
| `kafka poll failed: authentication refused` | `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, `KAFKA_SASL_MECHANISM` against the Kafka user; a rotated password needs a restart |
| `kafka poll failed: the broker's certificate is not trusted` | `KAFKA_SSL_CA_FILE` holds the CA of this cluster; a new CA needs a restart |
| `kafka poll failed: not allowed` | the user's ACLs: `Read` and `Describe` on the topic, `Read` on the group `KAFKA_CONSUMER_GROUP` |

There is no dashboard or alert for this service yet.
