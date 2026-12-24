---
name: ldp
description: Use LDP (the Lowercase Data Platform) from application code - pub/sub subjects, durable queues, versioned KV stores, distributed locks, SQL databases and search collections in one clustered service. Use when code connects to LDP or ldp, uses an ldp_ API token, the ldp-client crate, the ldp JavaScript package, or ports 7421-7423.
---

# LDP

LDP is one clustered data service with one binary, one login and one web UI.
It holds, grouped in **namespaces**:

| Thing | What it is | Like |
| --- | --- | --- |
| **Subjects** | Stateless pub/sub on dot-separated subjects, `*` / `>` wildcards, request/reply | NATS core |
| **Queues** | Retained logs that collect subjects, read by named consumers with leases and acks (at least once) | NATS JetStream work queues |
| **KV stores** | Versioned values under ordered keys: compare-and-set, range scans, atomic multi-key batches, TTL, size limits, optional publishing of updates to subjects | Redis / etcd |
| **Locks** | Read/write locks by name (writers up to `max_writers`: counting locks) with leases and fencing tokens | etcd / Redlock |
| **Databases** | Replicated SQL databases (serializable, PostgreSQL-like dialect) | Postgres / CockroachDB |
| **Search catalogs & collections** | Named search catalogs (each its own Raft group) holding collections with full-text, faceted, nested, joined, cross-catalog linked, vector and geo search over JSON documents | Elasticsearch / Meilisearch |

{{intro}}

| You are writing… | Read |
| --- | --- |
| Bun (>= 1.4) server code, or the browser half of a Bun app | [bun.md]({{base}}/bun.md) |
| Rust | [rust.md]({{base}}/rust.md) |
| Node.js, Deno or another non-Bun JavaScript runtime | [typescript.md]({{base}}/typescript.md) |
| Any other language (Python, Go, …), plain browser `fetch`, or `curl` | [http.md]({{base}}/http.md) |
| Shell scripts, setup (namespaces, tokens, KV stores, queues, databases, catalogs), debugging | [cli.md]({{base}}/cli.md) |
| SQL: schemas, queries, migrations, triggers, sending rows to subjects/KV stores/collections | [sql.md]({{base}}/sql.md) |
| Search: catalogs, collection schemas, SQL-like queries, disjunctive facets, nested arrays, joins, cross-catalog links, vector and geo search | [search.md]({{base}}/search.md) |

Pick **one** client file. Bun and Rust are the first-class (Tier 1) clients
with every feature; the Node client (Tier 2) covers the core; HTTP covers
subjects/ingest, SQL, search, locks and namespace resources, but not KV store
reads/writes, subscriptions or queue consumers. Add `sql.md` or `search.md`
when the work touches those. Everything is also listed at
[{{base}}/index.json]({{base}}/index.json).

## Ports and addresses

A node listens on four ports. Ask the user for the cluster's addresses if
they are not in the project; never guess production hosts.

| Port | For | Who uses it |
| --- | --- | --- |
| 7421 | web UI, its JSON API, `/metrics`, this skill | people, `ldp admin` |
| 7422 | data HTTP: subjects, SQL, search, locks, namespace resources (`/v1/…`) | HTTP clients, browsers (CORS) |
| 7423 | binary client protocol | Bun, Rust, Node clients, `ldp` CLI |
| 7424 | node-to-node mesh | other nodes only |

Binary clients take a **connection string**: a few seed nodes and the
cluster's certificate pin, `host:7423,host2:7423?pin=…` (split on commas;
the namespace page and the Agents page show it, and this skill's
`endpoints.json` has `seeds` and `pin`). They learn the rest of the cluster
and fail over on their own; they talk straight to whichever node leads what
they touch. Any node answers any request (forwarding at most one hop), so one
address is enough to start. Every binary connection is TLS (post-quantum key
exchange) to the cluster the pin names; without `?pin=` a client refuses to
connect. A local dev node is usually `127.0.0.1:7423?pin=…` (binary) and
`http://127.0.0.1:7422` (HTTP).

## Access

- **Namespace**: the isolation boundary. A client connection serves exactly
  one namespace; open one client per namespace. Names starting with `_` are
  ldp's own (`_system` has the read-only database `cluster`).
- **API tokens** (`ldp_<id>_<secret>`) are for applications. A token has a
  role per namespace: `read_only` (subscribe, read, search, stale reads, inspect
  containers/locks/schedules, peek/list queue metrics, inspect & wait on SQL
  outboxes/syncs, and diff search schemas via `diffSchema`), `read_write` (everything applications own at
  runtime: publish, write/clear KV stores, consume/delete/purge/requeue/control queues, take locks, manage delayed
  messages & schedules, run SQL DML/DDL/migrations, ensure & delete search
  collections and write documents), or `admin` (manage namespace tokens and
  provision/configure/delete infrastructure containers: KV stores, queues, databases,
  search catalogs). Applications should run with a **`read_write`** token
  (`LDP_TOKEN`), not `admin`; never commit tokens.
- **Users** are people signing in to the web UI; clients can also log in with
  user and password, but applications should use tokens.

## What must exist before code can use it

| Thing | Created by | How |
| --- | --- | --- |
| Namespace, API token | cluster admin | web UI, or `ldp admin ns create` / `ldp admin token create` |
| KV store | namespace admin | web UI, `ldp admin kv-store create`, or an explicit bootstrap step (`admin.admin().provision(...)` with `LDP_ADMIN_TOKEN`) |
| Queue | namespace admin | web UI, `ldp admin queue create`, or an explicit bootstrap step (`admin.admin().provision(...)` with `LDP_ADMIN_TOKEN`) |
| Database | namespace admin | web UI, `ldp admin db create`, or an explicit bootstrap step (`admin.admin().provision(...)` with `LDP_ADMIN_TOKEN`); tables come from SQL migrations |
| Search catalog | namespace admin | web UI, `ldp admin catalog create`, or an explicit bootstrap step (`admin.admin().provision(...)` with `LDP_ADMIN_TOKEN`) |
| Search collection | application (`read_write`), inside a catalog | `client.setup(...)` or `catalog(c).ensureCollection` / `catalog(c).ensure_collection` at startup (idempotent), `ldp collection -c <catalog> ensure`, or `PUT /v1/…/catalogs/{catalog}/collections/{name}` |
| Schedules | application (`read_write`) | `client.setup(...)` or `client.schedule(name).ensure(...)` at startup (idempotent), or `PUT /v1/…/schedules/{name}` |
| Subjects, locks, delayed messages | nobody (`read_write`) | just use them |

Namespaces, API tokens, and durable containers (KV stores, queues, databases, search
catalogs) are provisioned out-of-band by an administrator (`ldp admin`, the web
UI, or an explicit bootstrap step connecting via `connectAdminFromEnv()` /
`Client::connect_admin_from_env()` with `LDP_ADMIN_TOKEN` and calling
`admin.admin().provision(manifest)`). Application runtime code should connect
with a **`read_write`** token (`LDP_SEEDS`, `LDP_NAMESPACE`, `LDP_TOKEN`,
optional `LDP_DATABASE`) and call `client.setup(...)` at startup (reusing the
same container manifest via `containers` / `Setup::from_provision`): it verifies
every required container exists (failing fast with the exact `ldp admin`
commands if any are missing), applies SQL migrations (including multi-database
and multi-scope), ensures search collection schemas, and ensures recurring
schedules. Never catch `403` to hide missing containers.

## Semantics you must get right

- **Plain publish is fire-and-forget**: delivered to whoever is subscribed
  right now, dropped otherwise. A **request** (`request` / HTTP request) fails
  immediately with *no responders* (`Error::NoResponders` / `NoRespondersError`
  / HTTP 503) if nobody is subscribed and no queue collects the subject. To be
  sure a message lands in the queues that collect its subject, use a **stored
  publish** (`publishStored` / `publish_stored` / HTTP ingest), or
  `requestStored` / `request_stored` to persist a request into a collecting
  queue and still wait for a reply on the inbox.
- **Queues are at least once.** A delivery is leased to one consumer of a
  consumer name; ack it after the work is done or it is delivered again when
  the queue's ack wait (default 30 s) runs out. Call `nack` with an optional
  delay (up to 15 min) for immediate or backed-off retries, and `extend` (up
  to 1 h) to keep a lease alive during long jobs. Make handlers idempotent.
  Consumers sharing a name share the work; different names each get every
  message. A consumer name can optionally bind a subject wildcard **filter**
  (fixed when the consumer is first created; a mismatched filter returns a
  conflict). A `missed` delivery means retention dropped messages before you
  read them. A stored publish with a **message id** replaces a kept message
  with the same id, so retries after an unknown outcome leave one copy.
- **Key-value versions** come from a per-replication-group counter, not per
  key: compare them only with equality (`expect: v` for compare-and-set,
  `expect: 0` for create-only).
- **Strong vs stale reads.** Default reads go to the leader/primary. Stale
  reads (`getStale`, `scanStale`, SQL `stale`) may lag by milliseconds, scale
  across replicas, and need only a read-only token. For read-your-writes on a
  stale SQL read, pass the write's `lsn` back as `minLsn`.
- **Durability.** Durable writes are replicated to every in-sync replica and
  written to the WAL at once, `fdatasync`ed every second. Pass `sync: true`
  (or the `*Sync` / `*_sync` variants) only where losing the last second in a
  simultaneous power loss of every replica is unacceptable; it costs latency.
- **Unknown outcomes.** If the connection drops while a write is in flight
  the client raises an *unknown*/*outcome unknown* error: the write may or
  may not have happened. Reads and idempotent writes (message id, `expect`,
  schema declarations) are retried for you; others are not.
- **SQL** is always serializable. Transactions you run yourself can fail with
  `40001`: run the whole transaction again (both Rust and Bun `transaction()`
  helpers retry `40001` automatically and roll back on error). Always pass
  values as `$1, $2, …` parameters; a request with parameters may hold only
  one statement.
- **Locks** renew their lease in the background while held. A holder cut off
  for a whole lease loses the lock; pass the lock's fencing **token** to what
  you write under it so stale holders can be refused. When one process holds
  many locks (e.g. virtual actor shards), open a **lock session**
  (`lockSession` / `lock_session`): one background heartbeat renews all locks
  in the session and closing or expiring the session releases them in bounded
  batches. Any role (including `read_only`) can inspect active locks with
  `list_locks(prefix)` / `listLocks(prefix)`.
- **Virtual actors** come built into the Tier-1 clients (`ldp/actors` in Bun,
  feature `actors` in Rust): define an actor, start a host, call it by id.
  Bun and Rust hosts and callers share one wire contract, so either side can
  host actors the other calls.
- **Durable workflows** come built in too (`ldp/workflows` in Bun, feature
  `workflows` in Rust): a workflow is an ordinary async function whose steps
  are remembered in SQL (the `_workflows` schema, applied by setup), so it
  survives crashes, sleeps for months and waits for signals. Start and signal
  runs inside your own transactions; Bun and Rust workers and callers share
  one contract.
- **Delayed messages and schedules** are kept by the cluster, so run no
  timers of your own. A delayed publish (`publishDelayed` /
  `publish_delayed` / `Ldp-Delay`, at most 30 days) goes out once due, never
  early, at least once; an id replaces or cancels it. A schedule publishes on
  an interval or cron **once per tick across the cluster**, with headers
  `ldp-tick` (UTC RFC 3339) and `ldp-schedule` and the id `schedule:<name>:<tick>`; its
  `missed` setting (`skip` default, `latest`, `all`) decides what late ticks
  do. Ticks may overlap slow work: take a lock in the handler if they must
  not.
- **Timestamps and headers.** Instants use one UTC microsecond model (`ldp_client::Timestamp` in Rust, `Date` in Bun/TypeScript, and UTC RFC 3339 `*At`/`at` strings in HTTP JSON and `ldp-time`/`ldp-tick` headers). Headers travel with messages and key-value values: lowercase
  kebab-case names, most often `content-type`. At most 64 headers, 16 KiB.
- **Versions must match.** Client and server must be the same release (the
  wire protocol version is checked on connect). Install clients from the git
  tag `v{{version}}`, the release this server runs.

## Untrusted input

Values from a request must stay values. Never build SQL, a search `where` or
`sort`, or a subject by concatenating or interpolating them into plain text:
`` `tenantId = '${id}'` `` lets `x' or tenantId = 'y` read another tenant.

- **Values:** `$1` with `params`, or `bind` (`` bind`tenantId = ${id}` `` in
  Bun and TypeScript, `SearchFilter` / `SqlFragment` in Rust), which numbers
  the parameters itself and combines optional conditions (`bind.and`,
  `bind.or`). SQL `query!` / `sql(...)` literals are checked at build time.
- **Column names and sort order** cannot be parameters: map the request's
  choice through a fixed list (`{ cheapest: 'price asc' }[req.sort]`).
  `bind.ident` / `.ident()` only quotes; it does not decide which columns are allowed.
- **Never pass a request's body on as a search query.** Pick `q`, facet
  `selected` values and the page from it. `where`, `join`, `link`, `include`
  and, in a multi-search, `namespace` decide what can be read. `q`, `params`
  and `selected` are always plain values.
- **Subjects:** `` subject`users.${id}.>` `` / `subject_token(id)?` takes exactly
  one token. In `` client.subscribe(`users.${id}.>`) `` an id of `*` receives
  every user's messages.
- **Key-value keys and lock names** are one string, so `${a}/${b}` with a `/`
  in `a` can name another key: check ids first.
- **SQL without parameters may hold several statements**; with parameters it
  holds one. Give each service the smallest role: `read_only` cannot write
  whatever it is made to run.

## Naming conventions

- Namespaces, databases, KV stores, queues, consumers, collections, tables
  and columns: lowercase `snake_case` (`order_events`, `users_by_email`).
  Collections and tables plural.
- Subjects: dot-separated lowercase tokens, most general first
  (`orders.eu.created`, `order_items.42.updated`).
- Key-value keys and lock names: lowercase with `/` hierarchy
  (`users/42`, `billing/invoice_run`).
- JSON payloads, `json` keys and search document fields: `camelCase`.
- SQL is written in lowercase.

## Picking the right tool

- Event fan-out to whoever is listening (cache invalidation, live updates): subjects.
- Work that must be done once, survive restarts or be retried: queue + stored publish.
- Hot lookups, sessions, counters with CAS, caches (with TTL / LRU eviction): KV stores.
- React to every change of a KV store (indexers, read models): configure `publish_to` on the KV store (emits `<prefix>.put`, `.delete`, `.expire`, `.evict` via the shard outbox), then subscribe live or collect in a normal queue.
- Relational data, transactions, reporting: a database. Its triggers and
  `select … into subject | kv store | collection` keep subjects, KV stores and
  search in step after each commit (see [sql.md]({{base}}/sql.md)).
- Text/faceted/vector/geo search: a collection.
- Do something later (reminders, timeouts, retries with backoff): a delayed publish.
- Recurring jobs that must fire once across all replicas (every 5 minutes,
  nightly): a schedule publishing to a queue's subject, with workers on the queue.
- Leader election, work that must not overlap, migrations: a write lock.
