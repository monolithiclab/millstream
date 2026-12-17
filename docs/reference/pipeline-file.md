# Pipeline file reference

Every key of `pipeline.yaml`: its type, its default and what it does. The design behind the format is in the
[platform design](../specs/20261014.platform-design.md#4-the-pipeline-file), section 4; where a pipeline runs is the
[environment file](environment-file.md)'s business, not this file's.

The file sits at the root of a package, a directory that also holds its local actions, lessons and evals. It is one YAML
document, read strictly: an unknown key, a duplicate key or a value of the wrong type is an error, located by its line
and key path. A key left empty or set to `null` counts as unset. `millstream check` reads the file and reports
everything wrong with it ([What check reports](#what-check-reports)).

## Example

```yaml
pipeline: property-sourcing
description: Daily sourcing of renovation opportunities

vars:
  city: Lyon
  maxPrice: 400000
  minScore: 70

secrets: [homesiteToken]

triggers:
  daily: { cron: "0 6 * * *", tz: Europe/Paris }

streams:
  listings.raw: { retention: 90d, redact: [/seller/phone] }

steps:
  crawl:
    action: ./actions/crawl
    in: trigger.daily
    out: listings.raw
    config:
      filters: { city: "${vars.city}", maxPrice: "${vars.maxPrice}" }
      token: "${secrets.homesiteToken}"
  dedupe:
    action: dedupe
    in: listings.raw
    out: listings.unique
    config: { key: "item.addressNorm + ':' + string(item.surfaceM2)", window: 30d }
  score:
    action: ./actions/score
    in: listings.unique
    out: listings.scored
    concurrency: 8
  keep-good:
    action: filter
    in: listings.scored
    out: listings.shortlist
    config: { expr: "item.score >= vars.minScore" }
  analyst-review:
    action: review
    in: listings.shortlist
    out: listings.approved
    config: { inbox: analysts, timeout: 72h, editable: [/marginPct, /notes] }
  report:
    action: ./actions/report
    in: listings.approved

budget: { runUsd: 25 }
```

## Types

| Type | Written as |
| --- | --- |
| stream | A name of your choice, `listings.raw`. A stream exists because a step names it; `trigger.<name>` is reserved for the stream of a trigger |
| duration | `30s`, `1h30m`, or whole days, `90d`; always positive |
| rate | `<count>/<period>`, the period one of `s`, `sec`, `second`, `m`, `min`, `minute`, `h`, `hour`, `d`, `day`: `10/min` |
| expression | A string holding [CEL](https://cel.dev) ([Expressions](#expressions)) |
| JSON pointer | A path into an item's payload, starting with `/`: `/seller/phone` |
| schema | JSON Schema 2020-12, inline, or `{ $ref: schemas/listing.yaml }`, a YAML or JSON file of the package |

## Top-level keys

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `pipeline` | string | required | The pipeline's name, unique in a deployment: lowercase letters, digits and single dashes |
| `description` | string | none | What it is for, shown in the UI |
| `vars` | mapping | none | Variables and their default values ([Variables](#variables)) |
| `secrets` | list of names | none | The secrets the pipeline uses, each once ([Secrets](#secrets)) |
| `triggers` | mapping | required, unless `streams` imports one | What starts runs, by name ([Triggers](#triggers)) |
| `streams` | mapping | none | Settings of streams, and imports of other pipelines' streams ([Streams](#streams)) |
| `steps` | mapping | required | The steps, by name: at least one ([Steps](#steps)) |
| `budget` | mapping | no limit | What its agents may spend ([Budget](#budget)) |
| `limits` | mapping | no limit | `concurrency`: the most deliveries of this pipeline in flight, across all nodes |
| `placement` | mapping | any node | `labels`: labels a node must have to run its steps; a step's own `placement` replaces it |
| `insights` | mapping | on | Which problems the engine looks for ([Insights](#insights)) |
| `improve` | mapping | none | Accepted, and read by nothing yet: the improve loop is set in the environment file's `improve` |

```yaml
limits: { concurrency: 20 }          # a positive integer
placement: { labels: { region: eu } } # both key and value are strings
```

There is no version key: the engine identifies a revision by the hash of the whole package, so any change to any of its
files is a new revision.

## Variables

A variable is a named value its file, `config` and expressions read as `vars.<name>`. Its default gives its type.

```yaml
vars:
  city: Lyon        # a string
  maxPrice: 400000  # an integer
  region: null      # no default: a run fails until it is set
```

A run takes, for each variable, the first of these that is set:

1. `--var name=value` on the command line;
2. the environment variable `MILLSTREAM_VAR_<NAME>`, the name in upper snake case: `maxPrice` reads
   `MILLSTREAM_VAR_MAX_PRICE`, in every pipeline that declares `maxPrice`;
3. the default.

A value is taken as is when the default is a string, else read as JSON, and must have the default's type. With a `null`
default it may be any JSON value, and text that is not JSON is a string. Values are resolved when a run starts and kept
with it; an import run takes those resolved when its revision was applied. `millstream vars [dir]` prints each variable
with its value, its source and its environment variable.

## Secrets

`secrets` lists names only, never values. The environment file maps each name to a source, per pipeline; with such a
mapping (`secrets` in that file), a name it leaves out is an error of `check`. Without one, a name reads the environment
variable `MILLSTREAM_SECRET_<NAME>`, in upper snake case: `homesiteToken` reads `MILLSTREAM_SECRET_HOMESITE_TOKEN`.

A secret can be read in a step's `config` (`"${secrets.homesiteToken}"`) and as a review step's `notify`; an agent
action also names the one holding its API key. Item expressions cannot read secrets. A value is read when an item is
dispatched, so a missing one fails the items whose config needs it, not `check`. It is replaced by
`[redacted:<name>]` wherever it would show in logs, errors and metric labels, unless it is under 4 characters.

## Triggers

Each trigger has exactly one of `cron`, `manual`, `webhook` and `insight`. Firing one starts a run and puts one item on
the stream `trigger.<name>`, which steps read with `in`.

```yaml
triggers:
  daily: { cron: "0 6 * * *", tz: Europe/Paris, catchup: latest }
  rescore: { manual: {}, inputSchema: { type: object, required: [url] } }
  hook: { webhook: { rate: 30/min }, inputSchema: { $ref: schemas/listing.yaml } }
  alerts: { insight: { minSeverity: error, kinds: [cost, drift] } }
```

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `cron` | string | — | A schedule: five fields (minute, hour, day of month, month, day of week) or a descriptor such as `@daily` |
| `tz` | string | `UTC` | With `cron`: the IANA zone the schedule is read in, `Europe/Paris` |
| `catchup` | `latest`, `all`, `none` | `latest` | With `cron`: what to do with the times missed while no engine ran: fire the most recent one, each of them, or none |
| `manual` | `{}` | — | Fired by `millstream trigger`, the UI or the API only. It takes no keys |
| `webhook` | mapping | — | Fired by `POST /hooks/<pipeline>/<trigger>`, with the trigger's own token. `webhook: {}` takes every default |
| `webhook.rate` | rate | `60/min` | The requests accepted; one over it gets `429` |
| `insight` | mapping | — | Fired when an insight of another pipeline opens, reopens or gets more severe. `insight: {}` takes every default |
| `insight.minSeverity` | `info`, `warning`, `error` | the environment file's `improve.minSeverity`, `warning` unless set | The least severity that fires it |
| `insight.kinds` | string or list | every kind | The [kinds](#insights) that fire it |
| `inputSchema` | schema | none | What the input must match, and the schema of the trigger's stream. Not with `insight` |

What the trigger's item holds:

| Trigger | Payload |
| --- | --- |
| `cron` | `{trigger, scheduledAt}` |
| `manual` | The input given with `millstream trigger`, the UI or the API |
| `webhook` | The request's body: JSON, at most 1 MiB |
| `insight` | `{pipeline, insightId, kind, scope, severity, evidence}` |

`check`, and so `apply`, refuses a schedule or a zone that does not parse. In a revision applied before that rule, the
engine logs an error for it and the trigger never fires on schedule. Any trigger can also be fired by hand. The
[deployment guide](../guides/deployment.md#webhook-triggers) covers calling a webhook trigger, its token and its
answers.

## Streams

A stream needs no declaration. An entry here sets how its items are kept, or imports another pipeline's stream under a
name of this one's. An entry for a stream no step reads or writes is an error.

```yaml
streams:
  listings.raw: { retention: 90d, redact: [/seller/phone] }
  approved: { pipeline: property-sourcing, stream: listings.approved, retention: 30d }
```

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `retention` | duration | for ever | How long its items keep their payloads and artifacts. An expired item keeps its row, marked as expired |
| `redact` | list of JSON pointers | none | Values hashed in exported evidence bundles |
| `schema` | schema | none | Accepted, and read by nothing yet: the schemas checked are those of the actions and triggers writing the stream. An error on a `trigger.<name>` entry: set the trigger's `inputSchema` |
| `pipeline` | string | — | Imports: the pipeline to read from |
| `stream` | string | — | Imports: its stream, trigger and dead-letter streams included. Required with `pipeline` |

An import takes `pipeline`, `stream` and `retention` only, the last for this pipeline's copies of the items. Steps read
it like any stream and cannot write to it. It also starts runs: a pipeline that imports a stream needs no trigger. Each
run of the producer that publishes on the stream opens one run here, which receives copies of its items.

## Steps

```yaml
steps:
  score:
    action: ./actions/score
    in: [listings.unique, trigger.rescore]
    out: listings.scored
    config: { minRooms: 2 }
    concurrency: 8
    rate: 10/min
    timeout: 2m
    retry: { maxAttempts: 5, backoff: 30s }
```

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `action` | string | required | What runs ([Actions](#actions)) |
| `in` | stream or list | required | The streams it reads, `trigger.<name>` included |
| `out` | stream, list or routes | none | Where its outputs go ([Outputs](#outputs)); without it, outputs go nowhere |
| `config` | mapping | `{}` | The action's config, checked against its config schema; strings may hold `${…}` |
| `concurrency` | integer | `1` | The most deliveries of this step in flight, at least 1 |
| `rate` | rate | none | The most deliveries started per period |
| `timeout` | duration | `10m` | How long one attempt may take before its process is killed and the item retried |
| `retry` | mapping | below | How a failure that may pass is retried |
| `retry.maxAttempts` | integer | `3` | Attempts in all, the first included |
| `retry.backoff` | duration | `10s` | The longest wait before the first retry, doubled before each next one. The wait itself is drawn at random below it |
| `retry.maxBackoff` | duration | `10m` | The most the doubling reaches; not under `backoff` |
| `dlq` | stream | `<step>.dlq` | Its dead-letter stream, for items that failed for good and outputs no route took |
| `placement` | mapping | the pipeline's | `labels` a node must have, such as `{ gpu: "true" }` |
| `paused` | boolean | `false` | Starts the step paused: items wait for `millstream resume` |
| `fallback` | mapping | none | A second action for items the first one cannot take |
| `fallback.action` | string | required | That action; not a builtin. It runs with the step's `config` |
| `fallback.when` | string or list | `[abstain]` | When it takes over: `abstain`, the action declines an item; `error`, it fails without a retry |
| `fallback.auditRate` | number | `0` | Share of the items the first action handled, from 0 to 1, that the fallback also runs on for comparison. Both actions must declare `effects: none` |
| `lessons` | string | `lessons/<step>.yaml` when the package has it | Agent steps: the file of rules and examples added to the prompt |

### Actions

| Form | Example | Runs |
| --- | --- | --- |
| Local | `./actions/score` | An action directory of the package, with its `action.yaml` |
| Builtin | `filter` | A step of the engine itself: `filter`, `dedupe` or `review` ([Builtins](#builtins)) |
| Stock | `millstream/http-fetch` | An action that ships in the binary ([Stock actions](../guides/stock-actions.md)) |
| Registry | `lab/score-listing@2` | An image of a registry the environment file names; `@2`, `@2.1` or `@2.1.0` |

### Outputs

`out` has three shapes, for any step:

```yaml
out: listings.raw                               # every output goes to one stream
```

```yaml
out: [listings.raw, listings.audit]             # every output goes to each stream
```

```yaml
out:                                            # each output goes to the first route whose when holds
  - { when: "item.city == 'Lyon'", out: listings.lyon }
  - { when: "true", out: listings.other }       # a catch-all, if wanted
```

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `when` | expression | required | A condition over the output: `item`, `vars` and `run` |
| `out` | stream | required | Where the output goes when it holds |

An output that no route takes goes to the step's dead-letter stream, marked `unrouted`, so a gap in the routes is seen
and can be replayed. A list holds stream names or routes, never both. A `when` that fails on an output fails the
delivery, without a retry.

## Builtins

Builtins take their parameters under `config`, like any action, but these are read as written: they hold expressions,
not `${…}`.

| `filter` config | Type | Default | Meaning |
| --- | --- | --- | --- |
| `expr` | expression | required | Items for which it is true pass, unchanged; the others stop here, marked filtered |

| `dedupe` config | Type | Default | Meaning |
| --- | --- | --- | --- |
| `key` | expression | required | What makes two items the same |
| `window` | duration | for ever | How long a key holds back its duplicates |

A replay run has its own keys: `dedupe` does not hold back an item because an earlier run saw it.

| `review` config | Type | Default | Meaning |
| --- | --- | --- | --- |
| `inbox` | string | the step's name | The inbox items wait in: at most 64 letters, digits, dots, dashes and underscores |
| `timeout` | duration | none | How long an item may wait for a decision |
| `onTimeout` | `reject`, `approve` or `{ escalate: <inbox> }` | `reject` | What happens then; needs a `timeout`. Escalating moves the item to another inbox, with a fresh `timeout` |
| `editable` | list of JSON pointers | none | What a reviewer may change before approving, with everything below it |
| `reasons` | list of strings | none | Reason codes, each once; a rejection must then pick one |
| `display` | string | none | A Go text/template showing the item, over `item`, `key`, `id` and `step` |
| `notify` | URL or `{ secret: <name> }` | none | A webhook told of each item that arrives. Prefer the secret: the URL is a credential |
| `autoApprove` | expression | none | Items for which it is true are approved at once, by rule |
| `sampleRate` | number | `0.05` | Share of the items approved by rule also shown to a person, to measure the rule: from 0.01 to 1 |

## Expressions

Expressions are CEL, in two places, which see different names:

| Name | Holds | `${…}` in `config` | `filter`, `dedupe`, `autoApprove` | `when` of a route |
| --- | --- | --- | --- | --- |
| `vars` | The pipeline's variables | yes | yes | yes |
| `run` | `id`, `trigger`, `startedAt`, `revision` | yes | yes | yes |
| `secrets` | The declared secrets | yes | no | no |
| `item` | The payload | no | yes | yes |
| `envelope` | The item's `id`, `key` and `ts`, with the `attempt` and `step` | no | yes | no |

- A string of `config` that is one `${expr}` takes the expression's type: `"${vars.maxPrice}"` is an integer. Inside a
  longer string, the result is inserted as text.
- `config` is the same for every item of a run, so it cannot read `item`.
- `has(item.notes)` tests a field some items lack; reading a missing field is an error.
- An expression that fails on an item, or costs more than 10,000 CEL units, fails the item without a retry.

## Budget

```yaml
budget: { runUsd: 25, dayUsd: 100 }
```

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `runUsd` | number | no limit | The most one run may spend, in US dollars |
| `dayUsd` | number | no limit | The most the pipeline may spend in a day, UTC |

`0` is no limit. Under either budget, every agent action must set `runtime.agent.maxCostUsd`, which is held back
while the agent runs. When a budget is reached, the pipeline's agent steps pause until `millstream resume`.

## Insights

```yaml
insights: { every: 1h, disable: [slowStep] }
```

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `enabled` | boolean | `true` | Looks for insights in this pipeline |
| `every` | duration | `15m` | How often, besides the end of each run |
| `disable` | list | none | Kinds to leave out |

The kinds are `slowStep`, `failureCluster`, `cost`, `reviewPattern`, `waste`, `drift`, `distillable`, `unschedulable`
and `missedEffect` (platform design, [section 11.1](../specs/20261014.platform-design.md#111-insights)).

## What check reports

`millstream check` runs by itself, and before `run`, `serve` and `apply`, which stop on an error. Errors:

- an action, trigger or stream that does not exist; a stream read that no step writes; a declared stream no step uses;
- a step writing to a trigger's stream or an imported one; a `trigger.<name>` entry of `streams`
  without that trigger, or with a `schema` or an import;
- a cycle between steps;
- a trigger whose `cron` or `tz` does not parse;
- an expression that does not compile, or reads a variable or secret the file does not declare;
- `config` that does not match the action's config schema, with the variables at their defaults;
- a secret the environment file does not map for the pipeline;
- a producer whose output schema does not fit the input schema of a step reading it;
- a fallback that is a builtin or belongs to one, or whose output does not fit the first action's; an `auditRate` with
  an action that does not declare `effects: none`;
- an agent action without `maxCostUsd` under a budget, or whose API key is not among `secrets`;
- a lessons file that is missing, does not parse or is over `lessons.maxTokens`.

Warnings, which stop nothing:

- a stream written that no step reads; a trigger whose stream no step reads;
- a part of a schema that cannot be checked before a run;
- an action this machine cannot resolve, such as a container action without Docker; an image `millstream.lock` does not
  pin;
- an action whose image must be signed (the environment file's `registries`), without cosign on this machine;
- an action without a config schema that is given a config; lessons on a step that is not an agent's;
- an agent that can reach an action with `effects: external` without a `review` step, one without `autoApprove`, in
  between; an agent without `network`.

`millstream check a/ b/` also checks the packages against each other: their imports, the schemas across them, and
cycles between pipelines. `apply` checks them against every pipeline of the deployment.
