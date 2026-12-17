# Security model

What isolates what in a deployment, and what Millstream assumes about the data and code it handles. The settings to
apply on a server (tokens, TLS, signed images) are in the [deployment guide](deployment.md#security); the design is in
the [platform design](../specs/20261014.platform-design.md#15-security), section 15.

A deployment serves one organisation, on its own infrastructure, and may hold several of its pipelines. The open-source
edition has one user, behind one token.

## Isolation

| Between | What holds |
| --- | --- |
| Pipelines | A pipeline gets only the secrets mapped for it, has its own limits, and takes turns with the others for nodes. It reads another's items only through a stream it imports |
| Actions | Registry actions run in containers without capabilities, on a read-only root, without network unless their manifest asks for it. Local programs (`exec`) run as the node does, on a node started with `--allow-exec` and on the one inside `millstream run`: use them for code you trust |
| Agents | A fresh container for each item, with the tools, MCP servers and network the manifest declares, and no secret beyond the step's config. On a laptop without Docker, only if `agents.allowUnsandboxed` is set |
| Proposed code | A container without network or credentials, until a person accepts it. Actions with external effects are stubbed in a backtest |
| Nodes | A node fetches a package or a file only for a delivery it holds at that moment. `millstream nodes revoke` refuses it from then on |

## Agents read untrusted text

A crawled page or a document can try to steer a model, so an answer is treated as data from outside: it must match the
output schema before any step sees it, and `millstream check` warns when it can reach an action with external effects
with no person in between. The warning is advice. What protects you is the pipeline: a `review` step without
`autoApprove` between the agent and the effect. [Agents in production](agents.md) has the checklist.

## Secrets

A pipeline file names secrets, and the environment file says where each comes from: an environment variable or a file.
Values reach a node inside the deliveries that need them and are never written to its disk. They are replaced in logs,
events, error messages, metric labels, transcripts and recordings.

## Personal data

- **Retention**, per stream, expires payloads and files. The item's row stays, marked as expired, so lineage and counts
  hold.
- **Erasure**, `millstream purge --key`, removes an item's payload, key, files, transcripts and the errors that quote
  it, with everything derived from it, across pipelines, before it reports. It records neither the key nor the items
  asked for. Database backups taken before still hold them.
- **Evidence bundles** carry keyed hashes in place of the fields listed under `redact`, name no reviewer, and expire.
- **Logs** never hold a payload.

[Retention and purge](deployment.md#retention-and-purge) covers the operation.

## Supply chain

Registry actions and container images are pinned by digest in `millstream.lock`, and a registry may require a
[signature](deployment.md#security) as well. Releases are signed, with an SBOM for each archive.

## Report a vulnerability

Write to [contact@monolithiclab.fr](mailto:contact@monolithiclab.fr) with the details and a way to reproduce. Please
don't open a public issue for it.
