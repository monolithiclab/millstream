# Observing a pipeline

What a deployment records, and where to look at it: the web UI, the CLI, Prometheus and your own logs. Every pipeline
is instrumented from its first run, with nothing to install. The design is in the [platform
design](../specs/20261014.platform-design.md#10-observability), section 10.

## Events

Every change of state is an event in one table of the store. Metrics, run reports, insights, the live view and the API
are all read from it, so they agree with each other. `millstream tail` prints the stored events, and `-f` keeps
printing new ones:

```sh
millstream tail | grep runSettled | tail -1
```

```text
{"seq":117,"ts":"2026-10-20T16:26:17.508Z","pipeline":"listings","runId":"run_20261020T162614Z-960e8ee4_adhoc","kind":"runSettled","data":{"costUsd":0,"durationMs":2869,"state":"succeeded"}}
```

## The history of an item

An item never changes: a step reads one and publishes others, each naming its parents, across steps and pipelines. An
item's page in the UI shows every step it went through, each attempt with its duration, cost, error and agent
transcript, its payload and files, and where it was filtered and why.

## Run reports

`millstream report <pipeline> <run>` and the run's page in the UI give the critical path with each step's waiting and
working time, the slowest steps, the failures grouped by cause, the cost, and a comparison with the median of the last
ten runs. A run in progress shows when it should end, from that history.

## Metrics

Metrics are kept per minute in the store, so a laptop needs no time-series database. The main ones:

| Area | Metrics |
| --- | --- |
| Steps | `items_in`, `items_out`, `items_filtered`, `items_dead`, `items_unrouted`; `attempts_failed`, `retries`; `queue_depth`, `oldest_pending_seconds`; `delivery_latency_seconds`, `delivery_wait_seconds`, `delivery_work_seconds` |
| Runs | `run_duration_seconds`, `run_cost_usd` |
| Agents | `tokens_in`, `tokens_out`, `cost_usd`, `turns`, `duration_ms`, by model; `schema_validation_failures` |
| Review | `review_decisions`, by decision and reason code; `review_time_to_decision_seconds`; `review_samples`, by agreement |
| Fallbacks | `fallback_deliveries`, by which action answered; `fallback_handoffs`, `fallback_cost_usd`, `audits` |
| Nodes | `lease_expiries`, `deliveries_unschedulable`; `leases_held`, on `/metrics` only |

An action adds its own with one `metric` message, such as the pages a crawler fetched.

```sh
millstream metrics --pipeline property-sourcing --since 1h
millstream metrics --prometheus
```

A running engine serves the same series on `/metrics`, each name prefixed `millstream_`, a counter's ending in `_total`
(`millstream_items_out_total`), and each labelled with its pipeline. It adds a few of its own, such as `leases_held` by
node and `writer_batch_size`, which has no pipeline.
[Signing in and monitoring](deployment.md#signing-in-and-monitoring) sets up the scrape, and
[Alerting](deployment.md#alerting) lists the sample alert rules.

## The web UI

The UI is in the binary, served by `millstream run` on `127.0.0.1:7070` and by `millstream serve`, and updates live.

| View | Shows |
| --- | --- |
| Pipelines | Each pipeline's state, revision, last run, items and cost of the day, open dead letters |
| Graph | Steps and streams, with what is in flight, throughput, error rate, p95 latency and queue depth over them |
| Runs | A timeline per step, waiting and working, with the run's report |
| Streams and items | The items of a stream, filtered with an expression; an item's lineage, attempts, transcripts and files |
| Dead letters | Failed items grouped by error, to replay or discard |
| Inbox | The [reviews](review.md) and samples waiting for a person |
| Insights, Improve | What the engine noticed, and the [proposals](self-improvement.md) to decide; Improve appears when it is on |
| Metrics | Any metric by step, action, run or label, the view kept in the address |
| Lessons | The rules and examples of each agent step, and where each came from |
| Logs | The live log lines of the attempts running now |
| Nodes | The engines, and each node's slots, leases and health |

It is in English and French, in light and dark.

## Logs

Millstream stores no logs. The engine and the nodes write JSON lines on standard error, which your host keeps. Each
line about an item names its pipeline, run, step, item, delivery, attempt and node, the lines an action wrote to its
own standard error included, so the logs of one delivery are one query:

```sh
journalctl -o cat | jq 'select(.deliveryId == "dl_…")'
```

While someone watches in the UI, the nodes stream the lines of the current attempts live, and the API serves them on
`/api/v1/live/logs`. `millstream tail` reads events, not logs.

Millstream writes no payload to the logs itself. What an action prints on standard error and the text of its errors are
logged as they are, secrets aside, so an action that prints an item puts it there: log ids, as the Go SDK does.
