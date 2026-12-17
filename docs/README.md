# Millstream documentation

Start with the page that matches what you want to do. Every page is plain Markdown, and reads on GitHub or in an
editor as on [millstream.dev](https://millstream.dev).

## Use Millstream

| Page | Read it to |
| --- | --- |
| [Quickstart](guides/quickstart.md) | Run the example pipeline offline, with no model key, and approve its first reviews in the web UI, in five minutes |
| [Getting started](guides/getting-started.md) | Go from nothing to a running pipeline with an agent step and a human review, on a laptop, in about 40 minutes |
| [Example pipelines](guides/examples.md) | Start from a complete pipeline file: sourcing, lead qualification, document intake, support triage, content enrichment |
| [Agents in production](guides/agents.md) | Run agent steps whose answers are validated, whose cost is bounded and whose behaviour improves: schemas, abstain and fallback, sandbox, budgets, transcripts, evals, proposals |
| [Human review](guides/review.md) | Have people approve, edit or reject items, let a rule approve the obvious ones, and measure both |
| [Observing a pipeline](guides/observability.md) | Find what ran, what failed, what it cost and why: item history, run reports, metrics, the web UI, logs |
| [Insights and proposals](guides/self-improvement.md) | Use what the engine notices by itself, and turn it into validated changes |
| [Stock actions](guides/stock-actions.md) | Fetch URLs, write items to a file or post them to a webhook with the actions built into the binary: config, examples and outcomes |
| [Deployment](guides/deployment.md) | Run Millstream on a server: the container image, Docker Compose, systemd, remote nodes, failover, security, retention, backups and upgrades |
| [Security model](guides/security.md) | Know what isolates pipelines, actions, agents and nodes, and how secrets and personal data are handled |
| [When Millstream is the wrong tool](guides/when-not-to-use.md) | Find out, before you invest in it, whether another kind of tool fits better, and which |
| `millstream help` | Read the CLI guide and its topics in the terminal (source: [internal/cli/guide.md](../internal/cli/guide.md)) |

## Reference

| Page | Covers |
| --- | --- |
| [Action protocol](reference/action-protocol.md) | The specification of protocol 1, its rules numbered: write an action in any language, without an SDK |
| [Action manifest](specs/20261014.platform-design.md#61-manifest) | The keys of `action.yaml`: kind, effects, schemas, lifecycle and runtime (platform design, section 6.1) |
| [Pipeline file](reference/pipeline-file.md) | Every key of `pipeline.yaml` with its type and default, the expressions, and what `millstream check` reports |
| [Environment file](reference/environment-file.md) | Every key of `millstream.yaml` with its default and its `MILLSTREAM_*` variable, generated from the code |
| [HTTP API](../internal/api/openapi.yaml) | The OpenAPI document of `/api/v1`, also served by a running engine at `/api/v1/openapi.yaml` |
| [CLI](reference/cli.md) | Every command, its flags and examples, generated from the commands; `millstream <command> --help` prints the same |

The rest is for whoever changes Millstream or wants the reasoning behind it, and is read on GitHub: millstream.dev holds
the guides and the reference.

## Understand the design

| Page | Covers |
| --- | --- |
| [Architecture](development/architecture.md) | How the code is organised: the packages, and the path an item takes through them |
| [Platform design](specs/20261014.platform-design.md) | The full specification: concepts, execution model, agents, review, storage, self-improvement, UI, deployment |
| [Decisions](decisions.md) | Architecture decisions D1 onward, each with its reasoning and the cost if it turns out wrong |
| [UI design brief](design/20261015.ui-brief.md) | The web UI's look and feel, with the [design canvas snapshot](design/canvas/README.md) |

## Work on Millstream

| Page | Covers |
| --- | --- |
| [Contributing](development/contributing.md) | Requirements, the everyday commands, the gate, and how a change moves from spec to commit |
| [Testing](development/testing.md) | The test suites, the time budget, the store conformance suite, end-to-end, recordings and UI tests |
| [Soak test](development/soak.md) | The compressed week-long run of the Compose deployment under chaos, and its results |
| [Capacity benchmark](development/capacity.md) | What `make capacity` measures, how, and how to read it |
| [M5 exit scenario](development/m5-exit.md) | The end-to-end scenario that closes milestone M5: production evidence to accepted proposals |

## History and research

| Folder | Holds |
| --- | --- |
| [specs/](specs/) | Design specs, one per piece of work, dated `YYYYMMDD.<topic>-design.md` |
| [plans/](plans/) | Implementation plans, each paired with its spec and ending with execution notes on what was built |
| [reviews/](reviews/) | Reviews and retrospectives, such as the [post-mortem of the proof of concept](reviews/20261020.postmortem.md) |
| [research/](research/) | External reference material and feature requests: the [naming note](research/20261014.naming.md), a [competitive analysis](research/20261022.convex-workflow.md) of Convex Workflow, an [analysis of agentic harnesses](research/20261026.agentic-harnesses.md), an [analysis of self-improving software](research/20261105.self-improving-software.md) and the [request for run-wide aggregation](research/20261217.run-aggregation-request.md) |
| [design/](design/) | The UI design brief and the design canvas snapshot |

Parked ideas and follow-ups are in the [roadmap](../ROADMAP.md).
