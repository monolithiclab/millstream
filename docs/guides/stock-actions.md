# Stock actions

Millstream ships three actions in its binary: `millstream/http-fetch` reads a URL, `millstream/sink-file` writes
items to a file and `millstream/sink-webhook` posts them to a webhook. A step names one as `millstream/<name>`, with
no version: a stock action's version is that of the binary on the node that runs it (a node not yet upgraded runs
its older one), and it needs no registry, container runtime or build. The contract is in the
[M6 release design](../specs/20261116.m6-release-design.md), section 2.

Each runs as an exec action, `millstream action <name>`, so it gets the protocol's guarantees like any other:
at-least-once delivery, retries of what is retryable, and dead letters for the rest. Its config is checked against the
schema of its manifest by `millstream check`; `millstream test action millstream/<name> --conformance` runs the
[protocol conformance suite](../reference/action-protocol.md#conformance) against it.

Config values are interpolated once, when the run starts: `${vars.x}`, `${secrets.x}` and `${run.id}` work in any
key. A value that depends on the item is a separate CEL key (`urlExpr`, `bodyExpr`), compiled once and evaluated for
each item over `item`, `vars` and `envelope`.

## Secrets

A secret reaches a stock action only through interpolation, which also redacts it. Put it in `headers`, never in a URL:

```yaml
headers: { Authorization: "Bearer ${secrets.portalToken}" }
```

`http-fetch` stores the URL it fetched in its output, and both actions name the URL in their error messages, so a
token in a query string ends up in the store and the logs.

## millstream/http-fetch

Fetches a URL for each item with `GET` or `HEAD` and outputs the response. It reads and writes nothing outside
Millstream, so it declares `effects: none`; a write goes through `sink-webhook`.

| Key | Default | Meaning |
| --- | --- | --- |
| `url` | none | The absolute `http` or `https` URL to fetch. Exactly one of `url` and `urlExpr` |
| `urlExpr` | none | CEL over `item`, `vars` and `envelope` giving the URL, for each item |
| `method` | `GET` | `GET` or `HEAD` |
| `headers` | none | Request headers, over the default `User-Agent: millstream/<version>` |
| `timeoutSec` | `30` | The whole request's timeout, body included: 1 to 300 |
| `maxBytes` | 8 MiB | The largest body read: up to 256 MiB. A larger body fails the item |

One output per item: `{url, status, headers, body}`. `url` is the URL fetched, after redirects; `headers` holds the
first value of each response header. A text or JSON body (`text/*`, `application/json`, `application/*+json`) that is
valid UTF-8 and fits a protocol line is the output's `body`. Any other body, or one too large for a line, is stored as
the item's `body` artifact, with its content type's extension, and the output has no `body`. A `HEAD` has no body.

Redirects are followed within the first URL's origin (scheme, host and port) only, up to ten, so the headers never
reach another host. A redirect elsewhere is not followed: its response is the output, like a 4xx, and a filter or a
route decides what to do with it.

```yaml
fetch:
  action: millstream/http-fetch
  in: listings.raw
  out: listings.pages
  config:
    urlExpr: '"https://example.com/listings/" + item.id'
    headers: { Authorization: "Bearer ${secrets.portalToken}" }
```

| Outcome | When |
| --- | --- |
| Done | Any status under 500, redirects to another origin and 4xx included |
| Retryable | A 5xx, a network error or a timeout, a body cut short, a failed write of the `body` artifact |
| Non-retryable | A config error, a `urlExpr` that fails or gives no valid URL, a body over `maxBytes`, more than ten redirects |

## millstream/sink-file

Writes each item's payload to a file and emits nothing (`effects: external`).

| Key | Default | Meaning |
| --- | --- | --- |
| `path` | required | The file to write, an absolute path whose parent directory exists |
| `format` | `jsonl` | `jsonl` appends one line per item; `json` keeps a valid JSON array |

The path must be absolute: a stock action's working directory is scratch space, emptied before each delivery. The file
is on the node that runs the step, so with remote nodes each node writes its own; point `path` at shared storage when
one file must hold every item. `${run.id}` in the path gives each run its own file.

`jsonl` appends the item as one line and syncs it before answering. `json` rewrites the whole file through a temporary
file for each item to keep it a valid array, so it suits small outputs; use `jsonl` for large runs. Writers serialise
on a `<path>.lock` sidecar, which is never removed. A torn last line left by a crash stays in the file: the next
write starts on a new line, so it never swallows the next item, and a reader skips a line that does not parse.
A retry after a crash may write an item twice, never lose one (at-least-once delivery).

```yaml
export:
  action: millstream/sink-file
  in: listings.approved
  config: { path: "/data/out/${run.id}.jsonl" }
```

| Outcome | When |
| --- | --- |
| Done | The item is written and synced |
| Retryable | A write, sync or lock error, such as a full disk |
| Non-retryable | A config error, a missing parent directory, a `json` file that holds something other than an array |

## millstream/sink-webhook

POSTs each item to a webhook and emits nothing (`effects: external`).

| Key | Default | Meaning |
| --- | --- | --- |
| `url` | required | The absolute `http` or `https` URL to post to |
| `headers` | none | Request headers, over the default `User-Agent` and `Content-Type` |
| `bodyExpr` | the payload as JSON | CEL over `item`, `vars` and `envelope` giving the body: a map is sent as JSON, a string as `text/plain` |
| `timeoutSec` | `30` | The request's timeout: 1 to 300 |

Each request carries the delivery's idempotency key as an `Idempotency-Key` header, so a receiver that honours it
absorbs the retries of at-least-once delivery. Redirects are never followed, so the headers never reach another
server. Error messages name the method, URL and status only, never the response body, which may echo the headers.
With `bodyExpr`, the same action posts to a chat tool's incoming webhook.

```yaml
notify:
  action: millstream/sink-webhook
  in: listings.approved
  config:
    url: https://example.com/hooks/listings
    headers: { Authorization: "Bearer ${secrets.hookToken}" }
    bodyExpr: '{"text": item.id + " approved in " + item.city}'
```

| Outcome | When |
| --- | --- |
| Done | A 2xx |
| Retryable | A 429, a 5xx, a network error or a timeout |
| Non-retryable | Any other status, a 3xx included; a config error; a `bodyExpr` that fails or gives neither a map nor a string |
