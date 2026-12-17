# Example pipelines

Five complete pipeline files, each with the figures to watch once it runs. They show how the parts fit together for a
kind of work, to copy from. Their actions are yours to write: `lab/…` comes from a registry, `./actions/…` is in the
package, as agents always are. To run an example now, with its actions, take the [quickstart](quickstart.md). Every key
is in the [pipeline file reference](../reference/pipeline-file.md), and the figures come from the insights and metrics
of [Observing a pipeline](observability.md).

## Sourcing and scoring

Crawl listings daily, dedupe, score with an agent, price the shortlist, have an analyst approve, and render a PDF
report per deal. This is the reference pipeline.

```yaml
pipeline: property-sourcing
description: Daily sourcing of renovation opportunities

vars: { city: Lyon, maxPrice: 400000, minScore: 70, minMarginPct: 15 }
secrets: [sourceAToken]

triggers:
  daily: { cron: "0 6 * * *", tz: Europe/Paris }

streams:
  listings.raw: { retention: 90d, redact: [/seller/phone] }

steps:
  crawl-source-a:
    action: lab/crawl-source-a@1.2
    in: trigger.daily
    out: listings.raw
    config:
      filters: { city: "${vars.city}", maxPrice: "${vars.maxPrice}" }
      token: "${secrets.sourceAToken}"
  crawl-source-b:
    action: lab/crawl-source-b@0.9
    in: trigger.daily
    out: listings.raw
    config: { filters: { city: "${vars.city}", maxPrice: "${vars.maxPrice}" } }
  dedupe:
    action: dedupe
    in: listings.raw
    out: listings.unique
    config: { key: "item.addressNorm + ':' + string(item.surfaceM2)", window: 30d }
  score:
    action: ./actions/score-listing
    in: listings.unique
    out: listings.scored
    concurrency: 8
  keep-good:
    action: filter
    in: listings.scored
    out: listings.shortlist
    config: { expr: "item.score >= vars.minScore" }
  rentability:
    action: ./actions/rentability
    in: listings.shortlist
    out: listings.priced
  keep-profitable:
    action: filter
    in: listings.priced
    out: listings.selected
    config: { expr: "item.marginPct >= vars.minMarginPct" }
  analyst-review:
    action: review
    in: listings.selected
    out: listings.approved
    config: { inbox: analysts, timeout: 72h, onTimeout: reject, editable: [/marginPct, /notes] }
  report:
    action: lab/pdf-report@1
    in: listings.approved
    out: reports.pdf

budget: { runUsd: 25 }
```

| Figure | What it tells you |
| --- | --- |
| Intervention rate on `analyst-review` | How much of the shortlist still needs a person |
| Cost per approved item | What the agent spends per deal the analysts keep |
| `waste` insight on `score` | Agent spend on listings a later filter or reviewer discarded |
| Edit rate and most edited pointers | Where the analysts correct the pipeline, and which step to fix |
| Dead letters per crawler | A source that changed its pages |

## Lead qualification

Normalise inbound leads, dedupe, enrich, score the fit with an agent, and send the promising ones to a sales inbox
before the CRM.

```yaml
pipeline: lead-qualification
description: Qualify inbound leads before they reach the CRM

vars: { minFit: 60 }
secrets: [anthropicKey]

triggers:
  inbound: { webhook: { rate: 60/min } }

streams:
  leads.normalized: { retention: 180d, redact: [/email, /phone] }

steps:
  normalize:
    action: ./actions/normalize-lead
    in: trigger.inbound
    out: leads.normalized
  dedupe:
    action: dedupe
    in: leads.normalized
    out: leads.unique
    config: { key: "item.emailNorm", window: 90d }
  enrich:
    action: lab/enrich-company@1
    in: leads.unique
    out: leads.enriched
    rate: 30/min
  qualify:
    action: ./actions/qualify-lead
    in: leads.enriched
    concurrency: 4
    out:
      - { when: "item.fit >= vars.minFit", out: leads.promising }
      - { when: "true", out: leads.nurture }
  sales-review:
    action: review
    in: leads.promising
    out: leads.approved
    config:
      inbox: sales
      timeout: 4h
      onTimeout: { escalate: sales-leads }
      editable: [/tier, /owner]
      reasons: [notOurMarket, competitor, student, existingCustomer]
  crm-upsert:
    action: lab/crm-upsert@1
    in: leads.approved
  nurture:
    action: lab/nurture-export@1
    in: leads.nurture

budget: { dayUsd: 20 }
```

The qualifying agent is `actions/qualify-lead/`: its prompt in `prompt.md`, its answer's schema in
`schema/output.json`, and a manifest that sets its model and limits:

```yaml
name: lab/qualify-lead
version: 1.0.0
kind: agent
effects: none
output: { $ref: schema/output.json }
runtime:
  agent:
    harness: api
    model: claude-sonnet-5-5
    apiKeySecret: anthropicKey
    network: [api.anthropic.com]
    maxTurns: 2
    maxCostUsd: 0.05
```

| Figure | What it tells you |
| --- | --- |
| Intervention rate on `sales-review` | How many leads still need a salesperson's decision |
| Rejections by reason code | Which kind of lead the agent lets through wrongly |
| Cost per approved item | What qualification costs per lead sales keeps |
| Time to decision, p50 and p95 | Whether the inbox is staffed for the volume |
| `waste` on `qualify` | Agent spend on leads rejected for a reason known upstream |

## Document intake

Fetch invoices, extract their fields with an agent, validate them in code, and have accounts approve each one before it
is posted, the exceptions in a queue of their own.

```yaml
pipeline: invoice-intake
description: Extract, validate and post supplier invoices

vars: { minConfidence: 0.9 }

triggers:
  upload: { webhook: { rate: 120/min } }

streams:
  docs.extracted: { retention: 400d }

steps:
  fetch:
    action: ./actions/fetch-document
    in: trigger.upload
    out: docs.fetched
  extract:
    action: ./actions/extract-invoice
    in: docs.fetched
    out: docs.extracted
    concurrency: 6
  validate:
    action: ./actions/validate-invoice
    in: docs.extracted
    out:
      - { when: "size(item.issues) == 0 && item.confidence >= vars.minConfidence", out: docs.clean }
      - { when: "true", out: docs.exceptions }
  posting-review:
    action: review
    in: docs.clean
    out: docs.approved
    config:
      inbox: accounts
      timeout: 72h
      onTimeout: { escalate: accounts-leads }
  exception-review:
    action: review
    in: docs.exceptions
    out: docs.approved
    config:
      inbox: accounts
      timeout: 48h
      onTimeout: { escalate: accounts-leads }
      editable: [/supplier, /poNumber, /totalEur, /lines]
      reasons: [duplicate, wrongSupplier, missingPo, unreadable]
  post:
    action: lab/erp-post@1
    in: docs.approved

budget: { dayUsd: 40 }
```

An agent read the invoice and posting it moves money, so neither review has an `autoApprove`: a rule over the agent's
own figures would let a forged invoice through.

| Figure | What it tells you |
| --- | --- |
| Share of invoices reaching `exception-review` | How many the code could not validate |
| Exceptions by reason code | Whether the problem is the documents or the extraction |
| Edits and rejections on `posting-review` | What the validation misses |
| Most edited pointers on `exception-review` | Which fields the agent gets wrong |
| Cost per approved item | Extraction cost per posted invoice |

## Support triage

Classify tickets with an agent, draft a reply with another, and have support staff approve or edit each one.

```yaml
pipeline: support-triage
description: Classify tickets and draft replies for review

triggers:
  ticket: { webhook: { rate: 300/min } }

streams:
  tickets.unique: { retention: 180d, redact: [/customer/email] }

steps:
  dedupe:
    action: dedupe
    in: trigger.ticket
    out: tickets.unique
    config: { key: "item.ticketId + ':' + string(item.revision)", window: 7d }
  classify:
    action: ./actions/classify-ticket
    in: tickets.unique
    out: tickets.classified
    concurrency: 8
  draft:
    action: ./actions/draft-reply
    in: tickets.classified
    concurrency: 4
    out:
      - { when: "item.priority == 'p1'", out: replies.urgent }
      - { when: "true", out: replies.normal }
  urgent-review:
    action: review
    in: replies.urgent
    out: replies.approved
    config: { inbox: support-urgent, timeout: 30m, onTimeout: { escalate: support-leads }, editable: [/reply] }
  support-review:
    action: review
    in: replies.normal
    out: replies.approved
    config:
      inbox: support
      timeout: 8h
      onTimeout: { escalate: support-leads }
      editable: [/reply, /category]
      reasons: [wrongCategory, wrongFacts, wrongTone, needsEngineer]
  send:
    action: lab/helpdesk-reply@1
    in: replies.approved

budget: { dayUsd: 30 }
```

| Figure | What it tells you |
| --- | --- |
| Intervention rate and edit rate on `support-review` | How often the draft is sent as written |
| Rejections by reason code | Whether drafts fail on facts, tone or category |
| Time to decision on `urgent-review` | Whether urgent tickets get an answer within the half hour |
| Cost per approved item | What a sent reply costs in agent calls |
| Fallback coverage on `classify`, once distilled | The share of tickets the code handles without the agent |

## Content enrichment

Import a supplier feed nightly, skip unchanged products, enrich each one with an agent, check it against the taxonomy,
and have a merchandiser approve it before it reaches the catalogue.

```yaml
pipeline: catalog-enrichment
description: Enrich supplier products before they reach the catalogue

triggers:
  nightly: { cron: "0 2 * * *", tz: Europe/Paris }

steps:
  import:
    action: lab/feed-import@1
    in: trigger.nightly
    out: products.raw
  unchanged:
    action: dedupe
    in: products.raw
    out: products.changed
    config: { key: "item.sku + ':' + item.contentHash", window: 365d }
  enrich:
    action: ./actions/enrich-product
    in: products.changed
    out: products.enriched
    concurrency: 8
    config: { locales: [en, fr] }
  check:
    action: ./actions/check-taxonomy
    in: products.enriched
    out: products.checked
  merch-review:
    action: review
    in: products.checked
    out: products.approved
    config:
      inbox: merchandising
      timeout: 5d
      onTimeout: { escalate: merchandising-leads }
      editable: [/title, /category, /attributes, /descriptions]
      reasons: [wrongCategory, wrongAttribute, inventedClaim, tone]
  publish:
    action: lab/catalog-update@1
    in: products.approved

budget: { runUsd: 60, dayUsd: 80 }
```

| Figure | What it tells you |
| --- | --- |
| Edit rate on `merch-review` | The share of products a merchandiser still corrects |
| Rejections by reason code | Whether the agent invents, or only misfiles |
| Most edited pointers | Which attributes the agent gets wrong |
| `items_filtered` on `unchanged` | How much of the feed was skipped before any agent call |
| Cost per approved item | Enrichment cost per product published |
