# Human review

How items wait for a person, how that person decides, and what the decisions teach the pipeline. A `review` step is a
builtin: items arrive on its input stream, wait in an inbox, and leave on its output stream once approved, edited or
not. Every key of its `config` is in the [pipeline file reference](../reference/pipeline-file.md#builtins); the design
is in the [platform design](../specs/20261014.platform-design.md#8-human-review), section 8.

```yaml
analyst-review:
  action: review
  in: listings.selected
  out: listings.approved
  config:
    inbox: analysts
    timeout: 72h
    onTimeout: { escalate: leads }
    editable: [/marginPct, /notes]
    reasons: [overpriced, badLocation, needsVisit]
    notify: { secret: reviewWebhook }
    autoApprove: "item.marginPct >= 25"
    sampleRate: 0.05
```

A parked item holds no lease and no concurrency slot, so a review that takes three days blocks nothing else. Its run
stays open, `waitingReview` once nothing else is live, and finishes on the revision it started on.

## Decide

The inbox in the web UI shows each item, under the line the step's `display` template makes of it, with the editable
fields, the reason codes on a rejection, and a diff of any edit before you confirm. It works from the keyboard: `a`
approves, `r` rejects, `j` and `k` move between items. The CLI takes the same decisions:

```sh
millstream inbox list --inbox analysts
millstream inbox approve dl_8f3a2c --set /marginPct=18 --reason needsVisit
millstream inbox reject dl_91be07 --reason overpriced --text "Asking price 20% above the street"
```

- **Approve** publishes the item, as edited, on the step's output. An edit may change only the pointers under
  `editable`, and the edited item must still match the schema it was produced under.
- **Reject** stops the item there, filtered, with the reason code. When the step lists `reasons`, a rejection needs
  one.
- **No decision.** After `timeout`, `onTimeout` rejects the item (reason `timeout`), approves it, or moves it to
  another inbox with a fresh timeout. Without a `timeout`, it waits for as long as it takes.

A decision names the version of the review the reviewer saw. One made on a review that was escalated meanwhile is
refused as a conflict, and so is a second, different decision. Each decision records who, when, the reason and the
diff of any edit.

`notify` posts a message each time an item parks or escalates: the pipeline, the step, the item's key, the text
`display` makes of it, and a link. The key and that text leave Millstream, so keep personal data out of them if the
receiver must not have it. Slack's incoming webhooks render the message, and any other receiver can read it as JSON.
Set `ui.baseUrl` in the environment file, or the link points at `127.0.0.1:7070`.

## Let a rule approve, and measure it

`autoApprove` is an expression over the item. Items for which it is true skip the inbox and are recorded as approved by
`rule`. A share of them, `sampleRate` (5% by default, 1% at least), also goes to a person as a sample:

```sh
millstream inbox samples --inbox analysts
millstream inbox sample dl_5c20aa disagree --reason badLocation
```

A sample only measures the rule: the item has already gone on, and the decision never holds it back or recalls it. When
people disagree with the rule on more than one sample in ten, the step's `reviewPattern` insight becomes a warning.

## What is measured

| Figure | Is |
| --- | --- |
| Intervention rate | Items a person decided, over the items that reached the step. It falls as a pipeline learns |
| Decisions by outcome and reason code | Approved, rejected, approved by the rule, timed out, and why |
| Edit rate | Approvals by a person that changed something, and the fields changed most |
| Time to decision | From the moment the item parked to the decision |
| Sampled-rule agreement | Samples where the person agreed with the rule |

They are in the step's `reviewPattern` insight and, as series, in [`millstream metrics`](observability.md#metrics).

## What decisions become

Each edit is traced through the item's lineage to the step that last changed the value, never to a step that only
passed it on. In a development deployment, the [`improve` pipeline](self-improvement.md) turns the patterns it finds
into proposals:

| Pattern | Proposal |
| --- | --- |
| Five rejections or more that one field, known upstream, predicts | A `filter` before the most expensive step it can precede, backtested to drop at most 1% of past approvals |
| Three edits or more of one field, from one step | A rule and examples in that step's lessons file |
| 98% of at least 20 decisions are approvals without an edit | An `autoApprove` rule, still sampled |
| Three rejections or more with a text and no reason code | New codes for `reasons` |

The patterns are looked for in the last 24 hours. The drafting agent sees the reason codes, how many rejections came
with a text and no code, and the edits; it sees neither the texts nor who reviewed.
