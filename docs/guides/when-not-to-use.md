# When Millstream is the wrong tool

Millstream moves a stream of items through steps: code, AI agents and people. Each item is stored, retried, reviewed and
costed on its own, from a declarative file, by one server you run. It is not a durable function runtime, a batch
scheduler or a stream processor, and bending it into one costs more than picking the right tool. Read this before you
build on it.

## Your process is a function, not a stream of items

You want to write `charge(); sleep(3 days); if (!paid) remind(); …` in your own language and have it survive crashes:
loops, timers, waiting for any event, calling another workflow and using what it returns.

Millstream cannot do this. Its graph is fixed and has no loops: `millstream check` refuses a cycle. There is no durable
sleep and no "wait for this event"; the only long wait is a human review. An external callback arrives as a new run, and
matching it to an earlier one is up to you. Pipelines feed each other one way, and never return a value.

**Use a durable execution engine**: Temporal, Restate, DBOS, Inngest, or Convex Workflow if your app already runs on
Convex.

## A step must wait for all the others

You want to process 500 items in parallel, then write one report once every one of them is done.

A Millstream step sees one item at a time, and nothing waits for a whole run or a time window. Grouping, joins and
totals over many items belong in a database an action writes to, read by a later pipeline. This is on the
[roadmap](../../ROADMAP.md), not in the product.

**Use a batch orchestrator**: Airflow, Dagster or Prefect. They are also the better choice when your work is tables and
partitions rather than items, or when your team's pipelines are all Python and SQL.

## You have a high-volume stream

Every item passes through a database transaction, with its history, on one active engine. That pays off when an item is
worth seconds of work, a model call or someone's attention. It does not when you filter clicks or logs by the thousand
every second, or need an answer in milliseconds: retries, leases and the store are all overhead there. In between,
measure it with your own items before you commit.

**Use a stream processor**: Redpanda Connect or Vector to move and reshape events, Flink or Kafka Streams for windows
and joins.

## An action must run exactly once

Delivery is at least once. An action can be handed the same item again after a crash, even when it had already sent the
email. Millstream gives it a stable key to recognise the repeat, but the system it calls must honour that key.

**Use a database transaction** when the step and its effect live in the same database. A job queue inside that database,
or an engine whose steps commit with your data, such as DBOS or Convex, gives you what Millstream does not.

## You only need a background job

Resize the image after an upload, send the welcome email, run a script at 3 a.m. One step, no review, no lineage to
keep.

**Use your framework's job queue, or cron.** A pipeline file, a server and a store are a lot of machinery for one
function.

## The agent is the application

You are building a chat, or one agent that plans, calls tools and talks back. Millstream runs an agent as a step: one
item in, one validated answer out, with no conversation and nobody watching the tokens arrive.

**Use an agent framework or SDK** inside your own app. Such an agent can also be one action of a pipeline when its
output then needs checking, review or a budget.

## Nobody on the team writes code or runs servers

Pipelines are files in a repository, actions are programs, and you run the server, its database and its backups. There
is no hosted version and no visual editor, and one deployment serves one organisation, behind one token.

**Use a hosted automation tool**, such as Zapier, Make or n8n, when the job is connecting existing services.

## When it is the right tool

Items arrive, many of them or a few at a time, and each one is worth following. Some steps are code, some need a model,
some need a person to decide. You want to know why an item was rejected, what it cost, and what would change if you
edited a prompt, and you want all of it on your own machine. Start with the [quickstart](quickstart.md): it takes five
minutes.
