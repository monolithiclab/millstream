# Insights and proposals

How a pipeline learns from its own runs: what the engine notices by itself, how that evidence reaches a development
deployment, and how a change is drafted, validated and accepted. [Agents in production](agents.md) says what to record
so that there is something to learn from; the design is in the
[platform design](../specs/20261014.platform-design.md#11-self-improvement), section 11.

Changes are never made in production. Insights are computed there, evidence is exported, and a development deployment
drafts and validates the changes, which then ship in the package like any other.

## Insights

After each run, and every `insights.every` (15 minutes by default), the engine analyses the last 24 hours. No model is
called, so insights work in every deployment, with no API key.

| Kind | Finds |
| --- | --- |
| `slowStep` | A step that holds more than half of the critical paths of the last ten runs, split into waiting and working, or one whose p95 latency rose against the seven days before |
| `failureCluster` | Errors that say the same thing, with the share that recovered on retry: flaky ones need retries, the others a fix |
| `cost` | What an agent step costs per output and per approved item, by model, with its turns and schema failures |
| `reviewPattern` | What reviewers reject and edit, how long they take, and whether an approval rule still holds |
| `waste` | Items an agent was paid for that a later filter or reviewer discarded |
| `drift` | Answers of a step's code that its fallback agent disagrees with, found by audits |
| `distillable` | An agent step whose answers have become predictable enough for code |
| `unschedulable` | Deliveries no node can take |
| `missedEffect` | An applied proposal that did not do what its backtest predicted |

```sh
millstream insights list
millstream insights acknowledge in_81c1c912b20d93ff
```

An insight is one row for as long as its problem recurs, with its figures and sample items. Acknowledge it, or mute it;
it resolves by itself once it is no longer found. The pipeline file's
[`insights`](../reference/pipeline-file.md#insights) turns kinds off.

## Evidence

`millstream evidence export`, in production, writes a bundle: the open insights, a sample of items with their lineage
(500 by default, spread over the outcomes), review decisions, transcripts, and the package they ran on. A development
deployment imports it and reads it as history.

```sh
millstream evidence export --pipeline property-sourcing --since 30d
millstream evidence import evidence_20261020T162614Z_6c41e0b2a9d4.tar.gz   # in a development deployment
```

- Values at the pointers a stream lists under `redact` are replaced by a keyed hash: they compare, and cannot be read.
- Who reviewed, and the free text of a review, never leave production.
- A bundle expires after `improve.evidence.ttl`, 30 days by default, and development deletes it then.
- `millstream purge --key` lists the bundles that held the erased key.

[Moving evidence between deployments](deployment.md#moving-evidence-between-deployments) covers the operation.

## Proposals

In a development deployment with `improve.enabled`, and `improve.harness` naming the model harness to draft with, the
`improve` pipeline turns insights into proposals: a patch, its reasons, the insights it answers and a validation
report. It drafts from four kinds: `slowStep`, `failureCluster`, `reviewPattern` and `distillable`. The others are for
people.

| Kind | Changes |
| --- | --- |
| `config` | A step's retries, timeout or concurrency, a threshold, an approval rule, reason codes |
| `lessons` | A step's lessons file |
| `topology` | Steps inserted, moved or removed. The built-in drafts only insert a `filter`; `millstream backtest` validates a wider patch you write |
| `distill` | Code in place of an agent step, the agent kept as its fallback |

Validation replays the change over past items, compares each changed step before and after, and runs the evals. Then a
person accepts or rejects it, in the Improve view or with `millstream proposals`. Accepting one makes the open
proposals that overlap it stale. Once the accepted one is applied, revalidate a stale proposal you still want
(`millstream proposals revalidate`, or the Improve view): its patch is rebased on the new revision and validated again.

`improve` is a package like any other, embedded in the binary. Its steps call the public API with a token limited to
proposals, under its own budget, with transcripts. Fork it with `millstream init pipeline --from improve`.

## Code in place of an agent

The `distillable` insight names an agent step that had at least 500 deliveries in the last 24 hours
(`improve.distill.minDeliveries`, which a smaller pipeline lowers), and whose output schema bounds three quarters of
its fields or more (enums, booleans, numbers with both limits, short strings, fields copied from the input). It takes
two turns at most, with no tools, and where people review it, at least 95% of their decisions approve it unedited. The
candidates are ranked by the monthly cost they would save.

The engine then splits the step's history by time and by item. The drafting agent gets one part; the other is a holdout
it never sees. It writes a Go action that may abstain on any item it is unsure of, and validation asks of it, on the
holdout:

| Measure | At least | Key |
| --- | --- | --- |
| Agreement on the items it answers | 0.98 | `improve.distill.minAgreement` |
| Share of the items it answers | 0.6 | `improve.distill.minCoverage` |
| Items it answers | 200 | none |

The patch makes the code the step's action, and moves the agent under `fallback`:

```yaml
score:
  action: ./actions/score-rules
  in: listings.unique
  out: listings.scored
  fallback:
    action: ./actions/score
    when: [abstain]
    auditRate: 0.02
```

`auditRate` keeps sending a share of what the code answered to the agent, to compare. It needs both actions to declare
`effects: none`; without that, a comment in the patch says nothing will check the code. When the two disagree on more
than 5% of at least five audits, a `drift` insight says so.

## What an accepted proposal may do

An agent that read untrusted data wrote the patch, so the engine holds it to three rules:

1. **Its files.** A `lessons` proposal changes one lessons file, `config` and `topology` the pipeline file, `distill`
   the pipeline file and one new action directory. Links, file modes and paths outside the package are refused, when
   the patch is drafted and again when it is published.
2. **Where its code runs.** Only in a container with no network and no credentials, in backtests and evals alike;
   without a container runtime it is refused. This sandbox builds Go actions only: proposed code in another language is
   refused too. Publishing never builds or runs it. Once you accept and release it, the code is an action like any
   other, with the node's privileges, so read it as you would a colleague's.
3. **What is published.** The patch that was validated, by its hash, and no other.

Millstream holds no credential of your repository. `improve.publish` applies the accepted patch to the development
deployment (`apply`) or writes it to a file you commit (`patch-file`): [Publishing accepted
proposals](deployment.md#publishing-accepted-proposals). Once it runs, Millstream measures whether it helped ([Agents
in production](agents.md#5-improve-from-what-was-recorded)).
