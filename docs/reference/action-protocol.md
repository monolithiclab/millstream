# Millstream action protocol, version 1

How the engine and an action process talk. This page is the specification of protocol 1: enough to write an action in
any language without an SDK. The design and its reasoning are in the
[platform design](../specs/20261014.platform-design.md#63-the-action-protocol), section 6.3; the Go SDK (`sdk/go`)
and the Python one (`sdk/python`) implement this document.

## Purpose

An action is a program that turns one input item into zero or more output items. Millstream starts it as a child
process, hands it items one at a time, and collects what it emits. The protocol is the whole contract between the
two: an action needs no Millstream library, no network access to the engine and no knowledge of the log store.

## How to read the rules

The rules are the numbered items, R1, R2 and so on; the text around them explains. **MUST**, **MUST NOT**, **SHOULD**
and **SHOULD NOT** have the meaning of [RFC 2119](https://www.rfc-editor.org/rfc/rfc2119). Each rule says whom it
binds: the *action*, or the *engine*, which here includes the node that runs the process.

The numbers are stable: a new rule takes the next free number, wherever it sits on the page, and a withdrawn one stays
listed as such, its number never used again. Each rule ends with the checks of the [conformance suite](#conformance)
that test it, or says that none does. The suite tests actions, so no rule of the engine alone has a check there.

## Transport

- **R1** (engine) MUST write its messages to the action's standard input and read the action's from its standard
  output. *Not checked.*
- **R2** (action) MUST write nothing but protocol messages to its standard output, the output of its child processes
  included. *Checks: `framing`.*
- **R3** (action) SHOULD write its logs to standard error, one JSON object per line, and SHOULD NOT write payload
  values there. *Not checked.*
- **R4** (engine) MUST set `MILLSTREAM_WORKDIR` to a directory of this process alone, where its input artifacts are
  placed and its output artifacts are written. *Not checked.*
- **R5** (action) MUST NOT rely on a variable of the node's environment beyond those below; what it needs comes in
  `hello`. *Not checked.*

Standard error is free-form: the node re-emits each line with the run, step, item, delivery and attempt.

The engine passes as little of its environment as it can, so that the node's secrets do not reach actions:

| Kind of action | Starts in | Variables besides `MILLSTREAM_WORKDIR` |
| --- | --- | --- |
| `exec` | The action's directory | The node's `PATH`, `HOME` and `TMPDIR` |
| Stock | Its `MILLSTREAM_WORKDIR` | The node's `PATH`, `HOME` and `TMPDIR` |
| `container` | Its `MILLSTREAM_WORKDIR`, mounted at the same path in the container | The image's own |

## Framing

- **R6** (action, engine) MUST write each message as one JSON object on one line of at most **8 MiB** (8,388,608
  bytes), newline excluded. *Checks: `framing`.*
- **R7** (action, engine) MUST encode the line in UTF-8 and end it with `\n`. *Not checked.*
- **R8** (action, engine) MUST give every message a `type`, one of those its side writes, and every key below the JSON
  type this page shows. *Checks: `framing`.*
- **R9** (action) MUST ignore the keys it does not know. *Checks: `unknown-keys`.*
- **R10** (engine) MUST ignore the keys it does not know. *Not checked.*
- **R11** (engine) MUST announce a new protocol version in `hello` for a new message type or a change in meaning; a
  later revision of protocol 1 only adds optional keys. *Not checked.*

Keys are lowerCamelCase. Data too large for a line goes in an [artifact](#artifacts).

## Messages

### Engine to action

**`hello`** is the first message a process receives. It names the action and gives the step's config, already
interpolated for the run, and the run's variables.

```json
{"type":"hello","protocol":1,"action":"lab/score-listing","version":"2.1.0","config":{"minRooms":2},"vars":{"city":"Lyon"}}
```

- **R12** (engine) MUST send `hello` first and once, with `protocol`, `action`, `version`, `config` and `vars`.
  *Not checked.*
- **R13** (engine) MUST send a process only items with the same action digest, config, vars and lessons as its `hello`,
  and the same environment and mounts as it started with. *Not checked.*
- **R14** (action) MUST NOT answer `ready` to a `protocol` it does not speak: it exits as for malformed input (R39).
  *Not checked.*

So an action may prepare once (open clients, load models) and reuse that for every item.

An agent step's `hello` may also carry `lessons`, the step's lessons file as JSON: `rules` (each with `text`, and
optionally `source` and `added`) and `examples` (each with `input` and `output`, and optionally `why` and
`source`). The engine's agent adapter reads it; any other action may ignore it.

**`item`** hands the process one delivery: one item for one step.

```json
{"type":"item","delivery":"dl_3f…","id":"it_9a…","key":"listing-42","payload":{"url":"https://example.com/42"},"artifacts":[{"name":"page.html","path":"in/page.html"}],"run":{"id":"run_2026-10-14T06:00Z_daily","trigger":"daily","startedAt":"2026-10-14T06:00:00Z","revision":"5c1d…"},"attempt":1,"idempotencyKey":"7e2b…"}
```

| Field | Meaning |
| --- | --- |
| `delivery` | The delivery id; every answer about this item carries it |
| `id`, `key` | The item's id and key; `key` may be empty |
| `payload` | The item, any JSON value valid against the action's input schema |
| `artifacts` | Input files, already placed under `MILLSTREAM_WORKDIR` at `path`; an empty list without any |
| `run` | The run the item belongs to |
| `attempt` | 1 on the first try, then 2, 3… on retries; numbers go on after a dead-letter replay or a hand-off to the fallback, never reused |
| `idempotencyKey` | Stable across the attempts of this delivery, new on a replay run (see [Idempotency key](#idempotency-key)) |
| `audit` | Present and `true` on a fallback audit (see [Abstain and fallback](#abstain-and-fallback)); absent otherwise |

- **R15** (engine) MUST send every field of the table with each `item`, but `audit`, and MUST send only a payload that
  matches the action's input schema, when the manifest has one. *Not checked.*

**`shutdown`** asks the process to exit. The end of standard input means the same.

```json
{"type":"shutdown"}
```

- **R16** (engine) MUST send `shutdown` only between deliveries. *Not checked.*
- **R17** (action) MUST exit with status 0 after `shutdown`, within 5 seconds, and write nothing more to standard
  output. *Checks: `shutdown`.*
- **R18** (action) MUST treat the end of standard input as `shutdown`. *Not checked.*

The engine kills a process that has not exited after those 5 seconds.

### Action to engine

**`ready`** answers `hello` once the process can take items.

```json
{"type":"ready"}
```

- **R19** (action) MUST answer `hello` with `ready`, its first message, within 10 seconds of the start of its process.
  *Checks: `ready`.*

**`emit`** stages one output of the current delivery. `artifacts` lists files the action wrote under
`MILLSTREAM_WORKDIR`, by path relative to it.

```json
{"type":"emit","delivery":"dl_3f…","key":"listing-42","payload":{"url":"https://example.com/42","score":81},"artifacts":[{"name":"report.pdf","path":"out/report.pdf"}]}
```

- **R20** (action) MUST put one output in `payload`, any JSON value. *Not checked.*
- **R21** (action) MUST give every output a `key`, distinct from the others', when a delivery has several.
  *Checks: `keyed-outputs`.*

`key` is optional for a single output. The engine does not validate outputs against the action's output schema: an
output that does not match is caught by the next step's input schema.

**`metric`** records a measurement for the current delivery.

```json
{"type":"metric","delivery":"dl_3f…","name":"pages_fetched","value":12,"labels":{"source":"portal"}}
```

- **R22** (action) SHOULD name its metrics in Prometheus snake_case, and MUST give each one a name and a finite number
  as `value`. *Not checked.*
- **R23** (action) that spends money MUST report it as `cost_usd`, before it ends the delivery. *Not checked.*
- **R24** (engine) MUST ignore a metric of the delivery answered last that arrives before the next one is answered,
  instead of treating it as a violation. A new attempt of the same delivery, handed to the same process, starts afresh:
  the metrics that follow its `item` are its own. *Not checked.*

The engine records an attempt's metrics with the attempt and rolls them up per minute, labelled with the step; at most
256 per attempt are kept, and a metric without a name is dropped. A name the engine's own metrics use (`items_out`,
`queue_depth`…) is stored as `action_<name>`. One name has a meaning of its own: the `cost_usd` metrics of an attempt
add up to its cost in US dollars, recorded on the delivery and its run and counted against the pipeline's budgets
(platform design, sections 5.9 and 7.5). A late `cost_usd` is ignored like any late metric, so its spend would be lost.
An attempt the engine ends itself (a crash, a timeout, a protocol violation, an artifact failing it under R50) reports
no metrics, those already sent included, and is charged all that was reserved for it: for an agent, its `maxCostUsd`.

**`done`** ends the delivery successfully. Its staged outputs are published now, all together. The optional
`artifacts` lists the attempt's own files (see [Artifacts](#artifacts)), such as an agent's transcript.

```json
{"type":"done","delivery":"dl_3f…","artifacts":[{"name":"transcript.json","path":"transcript.json"}]}
```

**`error`** ends the delivery in failure. `retryable: true` asks for a retry with backoff; `false`, or no `retryable`,
sends the item to the step's dead-letter stream at once. The optional `artifacts` lists the failed attempt's own files,
kept so the failure can be investigated.

```json
{"type":"error","delivery":"dl_3f…","message":"portal answered 503","retryable":true}
```

- **R25** (action) SHOULD say what failed in `message`, without payload values. *Not checked.*

**`abstain`** ends the delivery without output: the action declines the item and says why in `reason` (optional).
Outputs it emitted for the delivery are discarded. The optional `artifacts` lists the attempt's own files, as on
`done` and `error`. See [Abstain and fallback](#abstain-and-fallback).

```json
{"type":"abstain","delivery":"dl_3f…","reason":"no rule covers listings without a surface"}
```

## Ordering

- **R26** (engine) MUST send the next `item`, or `shutdown`, only once the process has answered `ready` and ended the
  delivery it has. *Not checked.*
- **R27** (action) MUST answer an `item` with any number of `emit` and `metric` messages, then one `done`, `error` or
  `abstain`, within the step's `timeout`. *Checks: `item-answer`.*
- **R28** (action) MUST put the delivery's id in the `delivery` of each of those messages. *Checks: `item-answer`.*
- **R29** (action) MUST write nothing between deliveries: from `ready` to the first `item`, and from the end of a
  delivery to the next `item`, but a late `metric` of that delivery. *Checks: `idle-silence`.*
- **R30** (action) MUST stay ready for another `item` after its answer, until `shutdown`.
  *Checks: `idle-silence`, `audit-item`.*

The suite watches for R29 after an answer, not between `ready` and the first `item`.

A process handles **one delivery at a time**; concurrency comes from running several processes.

A process may be long-lived (the default for `exec` and `container` actions: it serves item after item) or per-item (the
default for agents: one `hello`, one `item`, then `shutdown`), as the
[manifest](../specs/20261014.platform-design.md#61-manifest)'s `lifecycle` says. An action written to this document
works under both.

## Errors and retries

- **R31** (engine) MUST publish a delivery's outputs on `done` only: one that ends in `error` or `abstain`, in a crash
  or in a timeout publishes nothing, so a retry starts from a clean slate. *Not checked.*
- **R32** (engine) MUST retry a retryable `error`, a crash, a timeout (the step's `timeout`, 10 minutes by default) and
  a protocol violation, with exponential backoff and jitter, up to the step's `retry.maxAttempts`; the item then
  becomes a dead letter. *Not checked.*
- **R33** (engine) MUST NOT retry a non-retryable `error`, an input that fails the action's input schema, or several
  outputs not all keyed or sharing a key: retrying would fail the same way. The item becomes a dead letter at once,
  unless the step's fallback takes it (R41). *Not checked.*
- **R34** (action) SHOULD stand being handed an item again. *Not checked.*
- **R35** (action) MUST NOT exit because of a config or a payload it cannot use: it answers the item, with an `error`
  (`retryable: false`) saying why, and stays up for the next one. *Checks: `malformed-config`.*

Delivery is at least once: an item may be handed to an action again after a crash, even when the action had already
acted on it. The [idempotency key](#idempotency-key) makes that safe.

The suite tests R35 with the config alone, and takes any answer to the item.

## Protocol violations

- **R36** (engine) MUST kill the process and retry the delivery on a protocol violation. *Not checked.*
- **R37** (engine) MUST kill the action's whole process group, so the children it started go with it, on a violation, a
  timeout or a lost lease. *Not checked.*
- **R38** (engine) MUST NOT send an `item` over the line limit: the delivery fails at once, not retryable, and the
  process is kept for the next item. *Not checked.*
- **R39** (action) MUST exit with a non-zero status, after logging why on standard error, on malformed protocol input:
  a line that is not JSON, a message `type` it does not know, or an `item` before `hello`. *Not checked.*

A protocol violation is:

- a line that is not a JSON object, is longer than 8 MiB, or holds a key of the wrong JSON type (a metric's `value`
  that is not a finite number, say);
- a `type` the engine does not know, or a message out of order (an `emit` before `ready`, a second `done`);
- a message for a delivery other than the current one, or any message between deliveries other than a late `metric`
  of the delivery just answered.

What an action writes after `shutdown` breaks R17, but the engine drops it.

Several outputs for one delivery where any has no key, or two share a key, is not a protocol violation but a
key-rule error: it is deterministic, so it is not retried (R33).

## Abstain and fallback

A step may name a second action, its `fallback` (platform design, section 11.5): typically hand-written rules as the
step's action, backed by an agent. An action that is unsure of an item answers `abstain`.

- **R40** (engine) MUST hand an abstained delivery to the step's fallback when its `when` lists `abstain` (the
  default). Otherwise, and when the fallback itself abstains, the item becomes a dead letter at once. *Not checked.*
- **R41** (engine) MUST hand a delivery that fails without a retry (R33) to a fallback whose `when` lists `error`.
  *Not checked.*
- **R42** (action) MUST answer an `item` carrying `audit: true` as any other. *Checks: `audit-item`.*
- **R43** (engine) MUST audit only when both actions declare `effects: none`, and MUST NOT publish an audit's outputs
  or retry it. *Not checked.*

The fallback works on the same step and the same item, so its outputs get the ids the first action's would have had; it
starts with its own retry budget, its attempts numbered on.

A fallback may also run on an item the first action already covered, to compare the two: an **audit**. Its outputs are
stored for comparison. Only actions without effects are audited, so an action that sees `audit: true` acts on nothing
outside Millstream anyway.

## Idempotency key

- **R44** (engine) MUST send the same `idempotencyKey` on every attempt of a delivery, and another when a replay run
  processes the item again. *Not checked.*
- **R45** (action) SHOULD, when it acts on another system (sending an email, writing to a CRM), declare
  `effects: external` in its [manifest](../specs/20261014.platform-design.md#61-manifest) and pass the key to that
  system, so that a retried request is recognised and not applied twice. *Not checked.*

The key is a hash of the step, the item's id and the run's generation. A replay run (`millstream replay`) is a new
generation. A dead-letter replay carries on the same delivery, and so does a hand-off to the fallback: both keep the
key.

## Artifacts

Files go through `MILLSTREAM_WORKDIR`, never through the protocol itself.

- **R46** (engine) MUST empty the working directory before every `item`, then place each of the item's artifacts at
  `in/<name>` and list them in `artifacts` with that path. *Not checked.*
- **R47** (action) MUST have written a file it names in `artifacts`, anywhere under the working directory, before it
  ends the delivery, and MUST leave it unchanged until the next `item` or `shutdown`: the node opens it after the
  answer. *Not checked.*
- **R48** (action) MUST give each artifact a file name as `name`: not empty, at most 255 bytes, not `.` or `..`,
  without `/`, `\` or a NUL byte, and distinct among one output's artifacts, or among the attempt's. *Not checked.*
- **R49** (action) MUST give as `path` a relative path that stays inside the working directory, passes through no
  symbolic link and ends at a regular file. *Not checked.*
- **R50** (engine) MUST fail a `done` delivery that names an artifact breaking R48 or R49 at once, not retryable and
  without killing the process, and one whose files the artifact store cannot take as a retryable error. *Not checked.*

`name` is how downstream steps see the file, `path` where it is. On `done`, the node moves every named file to the
artifact store, then reports the outputs with their artifacts; the files named by the outputs of a delivery that ends
otherwise are dropped. The same content is stored once per pipeline, whatever its name.

**Attempt artifacts** are the files `done`, `error` and `abstain` name in their own `artifacts`. They belong to the
attempt, by its number, never to an output, and are kept for a failed attempt too. On `error` and `abstain`, attempt
artifacts the node cannot take are dropped with a warning, and the action's own answer is reported.

## Conformance

`millstream test action <dir> --conformance [--timeout 5s]` checks an exec or container action against this document,
whatever it computes. It starts the action's process itself, with a temporary `MILLSTREAM_WORKDIR`, reads the raw
lines of its stdout and reports each check with the rules it tests, as passed, failed (with the reason) or skipped
(when a check it needs failed):

```text
PASS ready (R19): ready in 12ms
```

The item's payload, config and vars come from the action's first `tests/*.yaml` fixture, else the payload is
a minimal value of the input schema: its required properties, each empty, zero or its first enum value. In place of
`<dir>`, a stock action's reference (`millstream/http-fetch`) runs the suite against it: a stock action has no
fixtures, so `--conformance` is the only test it takes. The suite then sends an empty config, so each item is answered
with a config error, and it checks the framing and the lifecycle, not the outputs, which the stock actions' own
transcript tests cover.

| Check | Rules | Passes when |
| --- | --- | --- |
| `ready` | R19 | `hello` is answered by `ready`, first, within the timeout |
| `unknown-keys` | R9 | A `hello` and an `item` carrying a key the action cannot know are answered as usual |
| `audit-item` | R30, R42 | An `item` carrying `audit: true`, the second of its process, is answered as usual; the reason counts the metrics ignored for naming the first |
| `framing` | R2, R6, R8 | Every line the suite reads, in every process, is a JSON object of a type an action writes, of at most 8 MiB |
| `item-answer` | R27, R28 | An `item` gets `done`, `error` or `abstain` within the timeout, every `emit` and `metric` for its delivery |
| `keyed-outputs` | R21 | Several outputs of a delivery carry distinct keys (skipped with fewer than two) |
| `idle-silence` | R29, R30 | Nothing is written after the answer, over a short window, but a late `metric` of that delivery, and the process stays up |
| `malformed-config` | R35 | With a `null` config, then with every config value of an unexpected type, the process takes `hello` and answers the item, instead of exiting |
| `shutdown` | R17 | After `shutdown`, the process exits with status 0 within the timeout, writing nothing more |

Every wait of the suite is its `--timeout`, 5 seconds by default, in place of the engine's 10 seconds for `ready` and of
the step's `timeout`. The command exits 1 when any check fails. Agent actions are the engine's own adapter and are not
checked this way.
