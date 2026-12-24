# LDP over HTTP (any language, browsers, curl)

Part of the LDP skill ([SKILL.md]({{base}}/SKILL.md) explains the concepts;
read it first). Use this when there is no LDP client for your language
(Python, Go, Java, …), from plain browser code, or from shell scripts.

The **data port** (default 7422) serves applications. Every request carries an
API token: `Authorization: Bearer ldp_…`. Any node answers any request.
Authenticated endpoints also accept W3C `traceparent` (and `tracestate`)
headers to continue distributed OpenTelemetry traces when `--otlp-endpoint`
is enabled on the cluster (`ParentBased`: callers' `sampled` flags are kept
as-is, while unparented root traces owned by ldp use the cluster's
head-sampling rate, defaulting to 100%).

| Feature | Over HTTP |
| --- | --- |
| Publish to subjects, stored publish into queues, request/reply | yes: `POST /v1/namespaces/{ns}/subjects/{subject}` |
| Queue inspection, cleanup, requeue & flow controls | yes: `/v1/namespaces/{ns}/queues/{name}/messages\|purge\|requeue\|controls\|consumers/…` (`read_only` for `GET`, `read_write` for mutations) |
| Namespace resources (ensure/list/delete KV stores, queues, databases, catalogs) | yes: `/v1/namespaces/{ns}/kv-stores\|queues\|databases\|catalogs` (`admin` token for PUT/DELETE) |
| SQL (incl. transactions, stale reads, describe, outbox & sync status/waits) | yes: `/v1/namespaces/{ns}/databases/…` |
| Search (catalogs, collections, schema/diff, documents, queries) | yes: `/v1/namespaces/{ns}/catalogs/{catalog}/collections/…`, `/v1/namespaces/{ns}/multi_search`, `/v1/multi_search` |
| Locks | yes: `/v1/namespaces/{ns}/locks/…` |
| Subscribing, consuming queues, key-value reads/writes | **no**: use a binary client (Bun, Rust, Node) or the `ldp` CLI |

Status codes: 401 bad token or no access to the namespace, 403 the token's
role may not do this, 404 unknown thing, 503 temporarily unavailable (retry
with backoff), 507 search memory full. Error bodies are JSON with an `error`
field (and `code` for SQL).

Browsers can call the data port only if the server runs with
`--cors-origins`. A token in a browser is visible to every user: use a
`read_only` token on a namespace that holds only public data, and do writes
from a backend.

## Publish (subjects & queues)

```bash
curl -X POST -H "Authorization: Bearer $LDP_TOKEN" -H 'Content-Type: application/json' \
  -H 'Ldp-Msg-Id: order_77' -H 'Ldp-Header-Trace-Id: abc' \
  --data-binary '{"orderId":77}' http://127.0.0.1:7422/v1/namespaces/shop/subjects/orders.eu.created
# 202 {"ok":true,"reached":<local subscribers and nodes it went to>,"stored":<queues that stored it>}
```

- Publishing over HTTP is a **stored** publish: it answers once every queue
  collecting the subject has the message (503 if one could not store it: retry,
  ideally with a message id). `stored: 0` means no queue collects the subject.
- `Ldp-Msg-Id: <id>` replaces a kept message with that id, so retries are safe.
- `Ldp-Sync: true` (or `?sync=true`) waits for `fdatasync` on every in-sync replica.
- `Content-Type` becomes the message's `content-type` header; each
  `Ldp-Header-<name>: <value>` becomes header `<name>`. Other HTTP headers are dropped.
- `Ldp-Reply-To: <subject>` sets the reply subject.

**Request/reply**: add `Ldp-Request-Timeout: <duration>` (`2s`, `500ms`; a unit is required); the response is the first
reply (its payload as body, its `content-type` as `Content-Type`, its other
headers as `Ldp-Header-*`), 504 if none in time, 503 at once if nobody
listens on the subject.

## SQL

```bash
curl -H "Authorization: Bearer $LDP_TOKEN" -H 'Content-Type: application/json' \
  -d '{"sql":"select id, name from items where price < $1","params":[100]}' \
  http://127.0.0.1:7422/v1/namespaces/shop/databases/main/sql
```

Answer: `{"results":[{"columns":[{"name","type"}],"rows":[[…]],"tag","rows_affected"}],"session":null,"lsn":…}` (`lsn` when known).
Errors: `{"error","code"}` with the SQLSTATE; 400 SQL error, 404 unknown
database, **409 `40001` serialization failure: run the transaction again**,
503 `57P03` primary changing (retry), 503 `40003` commit outcome unknown,
507 `53100` disk headroom too low to spill an oversized response.

- Several statements without parameters run as one transaction, retried by
  the server on conflicts. A request with `params` must hold one statement.
- Large results stream directly as JSON without a 4 MiB response cap (spilling
  above 8 MiB automatically when disk headroom allows).
- Transactions across requests: send `{"sql":"begin"}`, then pass the
  answer's `"session"` back in every request (`{"sql":…,"params":…,"session":"…"}`)
  until `commit` / `rollback`. An idle session is rolled back after 60 s.
- `"stale": true` runs a read-only request on a replica; add `"minLsn": <lsn>`
  from an earlier answer for read-your-writes.
- Params: JSON numbers, booleans, null, strings (which take the type their
  place needs: decimal, date, uuid, timestamptz), objects/arrays (json).
- Values come back as JSON: ints and floats as numbers, decimals as strings,
  timestamps RFC 3339, intervals ISO 8601 durations, bytes `\x…` hex.
- `GET /v1/namespaces/{ns}/databases` lists databases;
  `POST …/databases/{db}/describe` `{"sql"}` types a statement without running it.
- **Cross-database read-only SQL:** `POST /v1/namespaces/{ns}/sql` (and
  `POST /v1/namespaces/{ns}/describe`) runs read-only queries across databases
  in the same namespace using `@db.table` (supports `"stale": true`, no
  sessions). Queries on `/databases/{db}/sql` can also read `@other.table`.
- **Outbox & sync observability (read-only + zero-polling waits):**
  `GET …/databases/{db}/outbox` and `GET …/databases/{db}/syncs` inspect
  backlog, dropped writes (including `docId`), and sync schema diagnostics;
  `POST …/databases/{db}/outbox/wait` (`{"lsn"?, "target"?, "follow"?: true, "timeoutMs"?}`)
  and `POST …/databases/{db}/syncs/{sync}/wait` long-poll until caught up.

The SQL dialect: [sql.md]({{base}}/sql.md).

## Search

```bash
# Ensure a collection schema inside an admin-created catalog (read_write token): created | updated | unchanged
curl -X PUT -H "Authorization: Bearer $LDP_TOKEN" -H 'Content-Type: application/json' \
  -d '{"fields":[{"name":"title","type":"text"},{"name":"price","type":"float","sort":true}]}' \
  http://127.0.0.1:7422/v1/namespaces/shop/catalogs/storefront/collections/products

# Upsert one document, or bulk import (JSON array or NDJSON)
curl -H "Authorization: Bearer $LDP_TOKEN" -H 'Content-Type: application/json' \
  -d '{"id":"1","title":"Red shoe","price":59}' \
  http://127.0.0.1:7422/v1/namespaces/shop/catalogs/storefront/collections/products/documents
curl -H "Authorization: Bearer $LDP_TOKEN" -H 'Content-Type: application/json' \
  --data-binary @products.ndjson \
  http://127.0.0.1:7422/v1/namespaces/shop/catalogs/storefront/collections/products/documents/import

# Search (POST JSON body; also sort: ["random()"], ["random('seed')"], or ["random('seed', field)"])
curl -H "Authorization: Bearer $LDP_TOKEN" -H 'Content-Type: application/json' \
  -d '{"q":"shoe","queryBy":["title"],"where":"price < $1","params":[100],"sort":["price asc"]}' \
  http://127.0.0.1:7422/v1/namespaces/shop/catalogs/storefront/collections/products/search

# Read a whole collection: take a snapshot, page by id until a page is empty, close it (see search.md)
curl -X POST -H "Authorization: Bearer $LDP_TOKEN" \
  http://127.0.0.1:7422/v1/namespaces/shop/catalogs/storefront/snapshots
curl -H "Authorization: Bearer $LDP_TOKEN" -H 'Content-Type: application/json' \
  -d '{"snapshot":"<id>","where":"id > $1","params":["<last id>"],"sort":["id"],"limit":5000}' \
  http://127.0.0.1:7422/v1/namespaces/shop/catalogs/storefront/collections/products/search
curl -X DELETE -H "Authorization: Bearer $LDP_TOKEN" \
  http://127.0.0.1:7422/v1/namespaces/shop/catalogs/storefront/snapshots/<id>

# Diff collection schema without creating or mutating (read_only)
curl -H "Authorization: Bearer $LDP_TOKEN" -H 'Content-Type: application/json' \
  -d '{"fields":[{"name":"title","type":"text","required":true}]}' \
  http://127.0.0.1:7422/v1/namespaces/shop/catalogs/storefront/collections/products/schema/diff

# Delete by filter (DELETE JSON body)
curl -X DELETE -H "Authorization: Bearer $LDP_TOKEN" -H 'Content-Type: application/json' \
  -d '{"where":"price = 0"}' \
  http://127.0.0.1:7422/v1/namespaces/shop/catalogs/storefront/collections/products/documents
```

All routes, schema types, query syntax, facets and cross-catalog links: [search.md]({{base}}/search.md).

## Delayed messages and schedules

A publish with `Ldp-Delay: <duration: 500ms / 30s / 5m / 1h30m>` (or `?delay=`) or
`Ldp-Deliver-At: <RFC 3339 or epoch ms>` is kept by the cluster and sent
when due (at most 30 days), answering 202 `{"ok","at","replaced"}` (`at` is UTC RFC 3339).
`Ldp-Msg-Id` replaces a delayed message waiting with that id.

| Request | Answer |
| --- | --- |
| `DELETE /v1/namespaces/{ns}/delayed/{msg_id}` | `{"ok","found"}` |
| `GET /v1/namespaces/{ns}/delayed?limit=100` | `{"delayed":[{dueAt,subject,msgId,headers,size,createdAt}],"more"}` |
| `PUT /v1/namespaces/{ns}/schedules/{name}` `{"subject","every":"5m"\|ms \| "cron","timezone","missed":"skip"\|"latest"\|"all","headers":{…},"payload"\|"payload_base64","paused"}` (read-write) | 201/200 `{"applied","schedule"}` |
| `GET /v1/namespaces/{ns}/schedules` · `GET …/schedules/{name}` | `{"schedules":[…]}` · the schedule (`nextAt`, `fired`, `missedTicks`, `lastFiredAt`, `createdAt`, `lastError`) |
| `POST …/schedules/{name}/pause` · `/resume` · `/run` (read-write) | the schedule |
| `DELETE …/schedules/{name}` (read-write) | 200; 404 none |

## Locks

| Request | Answer |
| --- | --- |
| `POST /v1/namespaces/{ns}/locks/{name}` `{"mode":"write"\|"read","maxWriters":1,"leaseMs":15000,"waitMs":0,"owner":""}` (all optional; `maxWriters` only with write: up to that many writers hold it at once) | 200 `{"token","leaseMs"}`; 409 not granted within the wait, or (`max_writers_mismatch`) other writers of the lock gave another `maxWriters`; 400 `maxWriters` with read |
| `POST /v1/namespaces/{ns}/locks/{name}/renew` `{"token"}` | 200; 404 not held with that token any more (stop working) |
| `DELETE /v1/namespaces/{ns}/locks/{name}?token=…` | 200; 404 as above |
| `GET /v1/namespaces/{ns}/locks` | `{"locks": [...]}` — locks held or waited for |

Over HTTP you renew the lease yourself, well before it ends (every third of it).

## Namespace resources (KV stores, queues, databases, catalogs)

`GET` requires any role in the namespace; queue message deletes/purges/requeues and
queue/consumer controls (`pause`/`resume`/`controls`/`delete`) require
`read_write`; container `PUT` (idempotent ensure) and `DELETE` require a
namespace `admin` token. `PUT` answers `201` (`created`) or `200` (`updated` /
`unchanged`), or `409` if an immutable setting (`tier`, `latest_per_subject`)
differs from the existing resource. No replica count is needed; `tolerance` (1 or
2 node failures to survive) and `read_replicas` override the namespace default:

```bash
# KV stores: GET /kv-stores, GET/PUT/DELETE /kv-stores/{name} (servers up to 0.2.5: /kvs)
curl -X PUT -H "Authorization: Bearer $LDP_TOKEN" -H 'Content-Type: application/json' \
  -d '{"tier":"memory","ttlSecs":900,"maxBytes":268435456,"whenFull":"evict"}' \
  http://127.0.0.1:7422/v1/namespaces/shop/kv-stores/sessions

# Queues: GET /queues, GET/PUT/DELETE /queues/{name}
# Operational inspection (`read_only`), cleanup, requeue, and flow controls (`read_write`):
#   GET    /queues/{name}/messages?limit=25&after=0&before=…&order=newest|oldest&subject=…
#   GET    /queues/{name}/messages/{seq}
#   DELETE /queues/{name}/messages/{seq}   |  POST /queues/{name}/messages/delete {"seqs":[…]}
#   POST   /queues/{name}/purge            {"beforeSeq":…,"subject":"…","limit":1000}   (or "all": true)
#   POST   /queues/{name}/requeue          {"seqs":[…] | "all":true,"subject":"…","targetQueue":"…","targetSubject":"…","keep":false,"limit":1000}
#   PATCH|POST /queues/{name}/controls     {"paused":false,"rateLimit":{"max":50,"perMs":1000,"burst":50}|null,"maxInFlight":32}
#   POST   /queues/{name}/pause | /resume
#   DELETE /queues/{name}/consumers/{consumer}
#   PATCH|POST /queues/{name}/consumers/{consumer}/controls  |  POST …/pause | …/resume
curl -X PUT -H "Authorization: Bearer $LDP_TOKEN" -H 'Content-Type: application/json' \
  -d '{"subjects":["jobs.mail.>"],"ackWaitSecs":60,"maxAgeSecs":259200}' \
  http://127.0.0.1:7422/v1/namespaces/shop/queues/mail_jobs

# Databases: GET /databases, GET/PUT/DELETE /databases/{name} (pass "backup": false to opt out of continuous backups while keeping live log shipping/replication; admin port exposes PUT|POST /api/namespaces/{ns}/databases/{db}/backup with enabled=true|false, and POST .../restore disables backups by default unless backup=true)
curl -X PUT -H "Authorization: Bearer $LDP_TOKEN" -H 'Content-Type: application/json' \
  -d '{"tolerance":2,"readReplicas":"all","backup":true}' \
  http://127.0.0.1:7422/v1/namespaces/shop/databases/main

# Catalogs: GET /catalogs, GET/PUT/DELETE /catalogs/{name}
curl -X PUT -H "Authorization: Bearer $LDP_TOKEN" -H 'Content-Type: application/json' \
  -d '{"tolerance":1,"readReplicas":"all"}' \
  http://127.0.0.1:7422/v1/namespaces/shop/catalogs/storefront
```

## Health

`GET /healthz` answers 200 `ok` when the node is part of a cluster with a leader, else 503.
