# Security model

What isolates what in a deployment, and what Millstream assumes about the data and code it handles. The settings to
apply on a server (tokens, TLS, signed images) are in the [deployment guide](deployment.md#security); the design is in
the [platform design](../specs/20261014.platform-design.md#15-security), section 15.

A deployment serves one organisation, on its own infrastructure, and may hold several of its pipelines. The open-source
edition has one user, behind one token.

## Isolation

| Between | What holds |
| --- | --- |
| Pipelines | A pipeline gets only the secrets mapped for it, once the environment file has a [`secrets`](../reference/environment-file.md) mapping: set one as soon as a deployment holds two pipelines. Without it, every pipeline reads the same `MILLSTREAM_SECRET_<NAME>` variables. Each has its own limits, and takes turns with the others for nodes. It reads another's items only through a stream it imports |
| Actions | Registry actions run in containers without capabilities, on a read-only root, without network unless their manifest lists destinations. Local programs (`exec`) run as the node does, on the node inside `millstream run` and `millstream serve` and on remote nodes started with `--allow-exec`: use them for code you trust |
| Agents | A fresh container for each item, with the tools the manifest lists, and without network unless it lists destinations. On a laptop without Docker, only if `agents.allowUnsandboxed` is set |
| Proposed code | A container without network or credentials, until a person accepts it; from then on it runs as any action does. Actions with external effects are stubbed in a backtest |
| Nodes | A node fetches a package or a file only for a delivery it holds at that moment. `millstream nodes revoke` refuses it from then on |

Two limits to plan for:

- **The network is all or nothing.** A manifest that lists any destination under `network` gets the container runtime's
  ordinary network: the list says what the action needs, and Millstream does not enforce it. Where that matters,
  restrict the node's outgoing traffic, on the host or with a proxy.
- **An agent's container holds all of the pipeline's secrets.** The adapter, the program that calls the model, receives
  every secret the pipeline declares, to redact them and to find the API key. It hands the harness that key alone, but
  both share the container. Declare in a pipeline with an agent only the secrets you would give that agent, and move a
  step needing a sensitive one, such as a CRM token, to a pipeline of its own that imports the stream.

## Agents read untrusted text

A crawled page or a document can try to steer a model, so an answer is treated as data from outside: it must match the
output schema before any step sees it, and `millstream check` warns when it can reach an action with external effects
with no person in between. The warning is advice. What protects you is the pipeline: a `review` step without
`autoApprove` between the agent and the effect. [Agents in production](agents.md) has the checklist.

## Secrets

A pipeline file names secrets, and the environment file says where each comes from: an environment variable or a file.
Values reach a node inside the pipeline's deliveries, and Millstream keeps them in memory there. What an action itself
writes, a secret included, goes to the delivery's working directory, removed when its process ends: on a remote node,
in memory when the host has a tmpfs (`$XDG_RUNTIME_DIR` or `/dev/shm`), else on disk, as on the engine's own node,
readable by the node's user only.

Millstream replaces the values in logs, events, error messages, metric labels, transcripts and recordings.

## Personal data

- **Retention**, per stream, expires payloads and files. The item's row stays, marked as expired, so lineage and counts
  hold.
- **Erasure**, `millstream purge --key`, removes an item's payload, key, files, transcripts and the errors that quote
  it, with everything derived from it, across pipelines, before it reports. It records neither the key nor the items
  asked for. Database backups taken before still hold them.
- **Evidence bundles** carry keyed hashes in place of the fields listed under `redact`, name no reviewer, and expire.
- **Logs.** Millstream writes no payload to its logs itself. It does log what an action prints on standard error, and
  the text of its errors, with only the secrets replaced: an action that prints an item has put it in the logs. A purge
  does not reach the logs your host keeps, so expire them on the same schedule.

[Retention and purge](deployment.md#retention-and-purge) covers the operation.

## Supply chain

`millstream lock` pins each registry action and container image by digest in `millstream.lock`: from then on another
image is refused, and until then `millstream check` warns. A registry may require a
[signature](deployment.md#security) as well. Releases are signed, with an SBOM for each archive.

## Report a vulnerability

Write to [contact@monolithiclab.fr](mailto:contact@monolithiclab.fr) with the details and a way to reproduce. Please
don't open a public issue for it.
