# The capacity benchmark

`make capacity` measures what one engine sustains, for the figures [the deployment
guide](../guides/deployment.md) publishes (D26, spec section 16). It is `TestBench` (`internal/e2e/bench`,
behind the `e2e` tag, skipped unless `BENCH_DURATION` is set).

```sh
make capacity                                   # both stores, the rate found held for 5 minutes
make capacity BENCH_STORES=sqlite BENCH_RATE=40 # one store, at 40 items a second, without the search
gh workflow run capacity.yml                    # the same on a GitHub runner, whose figures are the published ones
```

## The workload

One `millstream serve` process with its embedded node (200 slots) runs 20 pipelines of five one-in-one-out steps. Each
step is a Go exec action that waits 50 ms, as a step calling something would; payloads are 2 KB. One live stream is
open per pipeline, the insights projections run, and retention runs every minute. The stores are as a deployment has
them: SQLite on disk, and a Postgres container that flushes every commit (`pgtest.Durable`), unlike the tests' one.

The load is open-loop. Each pipeline's webhook opens one run a second holding the pipeline's share of the items,
whatever the engine keeps up with, so an engine too slow for a rate shows as a growing backlog, not as a slower load.
A rate is sustained when at most three seconds of arrivals are in flight at its end. The search doubles the rate, then
halves the interval down to a tenth, one minute a try; the rate found is then held for `BENCH_DURATION`, and lowered
by a tenth when it does not last. A rate that leaves more than two minutes of backlog ends that deployment: the next one
starts over on a new store.

Latency runs from the feed's output to the end of the fifth step, 250 ms of which is the actions' own wait. The memory
is the engine process's peak resident memory, sampled twice a second, without the actions' processes.

## Reading it

- `build/bench/report.md` is the table, `build/bench/<store>.log` the engine's log.
- Measure on a quiet machine. On macOS, Docker Desktop's proxy adds about 0.3 ms to every round trip to Postgres, five
  times what a database on the same host costs, and the engine makes many per delivery: Postgres figures taken there
  describe the proxy.
- CI's `e2e` job runs `make capacity-ci`, a minute at 20 items a second on each store, and fails when the engine's
  memory passes 150 MB (spec section 6.5). It does not judge throughput: shared runners vary too much.
