# LDP from Rust (Tier 1)

Part of the LDP skill ([SKILL.md]({{base}}/SKILL.md) explains the concepts;
read it first). `ldp-client` is the async (tokio) client for the binary
protocol, with every LDP feature, compile-time checked SQL and migrations.

## Install

Nothing is published to crates.io; depend on the repository at the server's
release tag:

```toml
[dependencies]
ldp-client = { git = "https://github.com/lowercase-ab/ldp-rs", tag = "v{{version}}" }
# optional features: "uuid", "decimal", "jiff" (dates/times), "json" (serde_json + Json<T>), "actors" (virtual actors)
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
bytes = "1"          # values, keys and payloads are `bytes::Bytes`
```

To refresh this skill from the node (over the connection string, so a node in
Docker is enough, no `ldp` binary), keep a small binary next to your
migrations one:

```rust
// src/bin/skill.rs — `cargo run --bin skill` (LDP_SEEDS, LDP_NAMESPACE, LDP_TOKEN)
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = ldp_client::Client::connect(ldp_client::Options::from_env()?).await?;
    ldp_client::skill::export_from(&client, ".claude/skills/ldp").await?; // same files as `ldp skill export`
    Ok(())
}
```

## Connect & app startup (`read_write` token)

```rust
use ldp_client::{Client, Options, Setup};
use std::time::Duration;

// Reads LDP_SEEDS, LDP_NAMESPACE, LDP_TOKEN, and optional LDP_DATABASE:
let opts = Options::from_env()?.name("orders-service");
let client = Client::connect(opts).await?;

// Declarative read_write startup: verifies admin-provisioned containers exist
// (fails fast with `ldp admin` commands if missing), runs multi-db/multi-scope
// migrations, and ensures search collections & schedules.
client
    .setup(
        Setup::new()
            .kv_store("sessions")
            .queue("mail_jobs")
            .migrations_dir("main", "./migrations"),
    )
    .await?;

// Or explicit Options::from_seeds("host:7423,host2:7423?pin=…", "shop", Auth::Token(token))
// … `Client` is cheap to clone; share one per namespace.
client.close().await;
```

`Auth::Password { user, password }` also works; applications should use
tokens. The client discovers the cluster, reconnects and re-subscribes on its
own. `client.take_error()` returns the last non-fatal refusal (for example a
publish with a read-only token).

`Error` variants: `Refused`, `RateLimited`, `IncompatibleVersion`, `Unreachable`,
`Disconnected`, `Closed`, `Invalid`, `Conflict` (expected version, `max_writers`,
or consumer `filter` mismatch), `Unavailable`, `Unknown` (a write's outcome is
unknown), `NotFound`, `Full` (KV store or lock session limit), `Timeout`,
`NoResponders` (no subscriber or collecting queue on `request`).

## Subjects: pub/sub and request/reply

```rust
let json = Headers::new().with("content-type", "application/json");
client.publish("orders.eu.created", "hello").await?;               // fire-and-forget
client.publish_with("orders.eu.created", &json, r#"{"orderId":1}"#).await?;
client.flush().await?;                                              // server processed all sent so far

let mut sub = client.subscribe("orders.*.created").await?;          // dropping it unsubscribes
while let Some(msg) = sub.recv().await {                            // None once the client closes
    // msg.subject, msg.payload (Bytes), msg.text()?, msg.json::<T>()? (feature `json`), msg.headers.get("content-type"), msg.reply
}

// Request/reply: responders publish to msg.reply.
// Fails immediately with Error::NoResponders if nobody listens and no queue collects the subject.
let mut service = client.subscribe("prices.get").await?;
let responder = client.clone();
tokio::spawn(async move {
    while let Some(msg) = service.recv().await {
        if let Some(reply) = &msg.reply { let _ = responder.publish(reply, "42").await; }
    }
});
let answer = client.request("prices.get", "apples", Duration::from_secs(2)).await?;
// Durable request/reply: stored into collecting queues, still waits for a reply on the inbox
let answer = client.request_stored("actors.s.1.ping", "hi", Some("req_1"), Duration::from_secs(5)).await?;
client.publish_with_reply("prices.get", "answers.mine", &Headers::new(), "pears").await?;
```

Put ids into subjects with `format!("users.{}.>", subject_token(user_id)?)`
(`ldp_client::subject_token`): an error unless the value is exactly one token.

## Queues

```rust
use ldp_client::Delivery;

// Waits until every collecting queue stored it; returns how many queues did (0: none collects it).
let n = client.publish_stored("jobs.mail", r#"{"orderId":77}"#, Some("order_77")).await?; // msg id → idempotent
client.publish_stored_with("jobs.mail", &json, "{}", None).await?;
client.publish_stored_sync("jobs.mail", "critical", None).await?;   // + fdatasync on every in-sync replica

// Optional .filter("jobs.mail.eu.>") binds a wildcard filter to this consumer name (fixed on creation;
// a mismatched filter returns Error::Conflict). .from_new() skips existing messages on first create.
let mut workers = client.queue("jobs").consumer("mail_workers").filter("jobs.mail.>").batch(64);
loop {
    match workers.next().await? {           // or workers.poll(Duration::from_secs(5)).await? → Option<Delivery>
        Delivery::Message(m) => {           // m.seq, m.subject, m.payload, m.text()?, m.json::<T>()?, m.headers, m.deliveries, m.reply
            // For long work, extend the lease (None resets to queue ack_wait; max 1h):
            let _lease = workers.keep_alive(&[m.seq], Duration::from_secs(30)); // auto-extends every lease/3 until dropped
            workers.extend(&[m.seq], Some(Duration::from_secs(60))).await?;
            match handle(&m.payload).await {
                Ok(()) => workers.ack(&[m.seq]).await?,                                  // or ack_sync
                Err(_) => workers.nack(&[m.seq], Duration::from_secs(5)).await?,         // retry after 5s (max 15m)
            }
        }
        Delivery::Missed { from, to } => tracing::warn!(from, to, "retention dropped messages"),
    }
}

// Inspection, single/bounded purge, DLQ requeue, live metrics & consumer controls:
let queues = client.list_queues().await?;        // live message_count, bytes_used, consumers[] lag
let dlq = client.queue("dlq_mail");
let peeked = dlq.peek(&PeekOptions::default()).await?; // also dlq.get(seq) (read_only OK)
for m in &peeked.messages {
    // m.time is ldp_client::Timestamp (UTC microseconds; Display/FromStr RFC 3339)
    let _meta = parse_dead_letter_headers(&m.headers); // origin_queue, consumer, subject, seq, deliveries, msg_id
}
dlq.requeue(&RequeueOptions::default()).await?;        // or requeue_all; delete source entries cleanly
dlq.purge(&PurgeOptions { before_seq: Some(100), limit: Some(500), ..Default::default() }).await?;
client.queue("jobs").set_controls("mail_workers", &QueueControls {
    paused: Some(false),
    rate_limit: Some(Some(RateLimit { max: 50, per_ms: 1000, burst: Some(100) })),
    max_in_flight: Some(Some(32)),
}).await?;
client.queue("jobs").consumer("old_workers").delete().await?; // idempotent
```

## KV stores

```rust
let users = client.kv_store("users");                                  // must exist (admin creates it)
let v = users.put("users/42", r#"{"name":"Ada"}"#).await?;       // → version (u64)
users.put_if("users/42", "…", v).await?;                         // compare-and-set; 0 = create-only; Err(Error::Conflict)
users.put_for("sessions/abc", "tok", Duration::from_secs(900), None).await?; // own TTL (ZERO = never), optional expect
users.put_with("users/42", &json, r#"{"name":"Ada"}"#, Some(v), None).await?; // headers, expect, ttl
users.put_fenced("rooms/r1", state_bytes, lock.token()).await?;  // header-guarded CAS (ldp-fencing-token); Err(Error::Fenced { stored, token }); also put_fenced_with, put_fenced_sync
users.put_sync("k", "v").await?;                                 // + fdatasync (also put_sync_with, delete_sync, delete_sync_if)

if let Some(e) = users.get("users/42").await? {                  // strong read; get_stale for any replica
    // e.version, e.time (Timestamp), e.headers, e.value (Bytes), e.fencing_token(), e.text()?, e.json::<T>()? (feature `json`)
}
let (page, more) = users.scan("users/", "users0", 100).await?;  // [start, end) in key order; "" end = no bound; scan_stale
users.delete("users/42").await?;
users.delete_if("users/42", v).await?;
users.delete_prefix("users/").await?;                            // non-empty prefix required; use users.clear().await? for all keys
let cnt = users.incr("hits/home", 1).await?;                     // atomic UTF-8 i64 counter → IncrResult { value, version }
users.decr_with("quota/u1", 5, Some(Duration::from_secs(120))).await?;                // also incr_with, incr_sync, decr, decr_sync

use ldp_client::KvWrite;
users.batch([                                                    // all or nothing (same tier + replica count); batch_sync
    KvWrite::put("users/43", "carol").expect(0),
    KvWrite::delete("users/41"),
]).await?;
```

### Publishing updates to subjects

Configure `publish_to` on a KV store (via `KvStoreSpec::new().publish_to("kv.products")`, the web UI, or `ldp admin kv-store publish`) to emit every `put`, `delete`, `expire`, and `evict` to `<prefix>.<op>` through the KV shard outbox. The payload is the raw value bytes on `put` (empty on removals), and headers carry `ldp-kv`, `ldp-key` (or `ldp-key-base64`), `ldp-op`, `ldp-version`, and `ldp-time`. Subscribe live or collect durably in a normal queue:

```rust
use ldp_client::{KvEvent, KvStoreSpec, Provision, QueueSpec};

// Bootstrap step with the admin token: the KV store publishes, a queue collects.
admin.admin().provision(
    Provision::new()
        .kv_store("products", KvStoreSpec::new().publish_to("kv.products"))
        .queue("product_events", QueueSpec::new(["kv.products.*"])),
).await?;

let mut consumer = client.queue("product_events").consumer("search_indexer");
loop {
    match consumer.next().await? {
        Delivery::Message(m) => {
            if let Some(ev) = KvEvent::from_headers(&m.headers) {
                // ev.kv, ev.key, ev.key_str(), ev.op (Put/Delete/Expire/Evict), ev.version, ev.time; m.payload is raw value bytes
                apply(&ev, &m.payload).await;
            }
            consumer.ack(&[m.seq]).await?;
        }
        Delivery::Missed { .. } => rebuild_from_scan().await,
    }
}
```

## SQL

All SQL runs through a `DatabaseHandle`: `client.db("main")` for a named
database or `client.default_db()?` for the client's configured default database.

```rust
use ldp_client::{sql_params, sqlwire::SqlValue};

let db = client.db("main"); // or client.default_db()? when default_database is configured
let results = db.sql("create table if not exists items (id int primary key, name text not null)", &[]).await?;
let rows = db.sql_stale("select count(*) from items", &[]).await?;   // Vec<SqlResult>

// Every call takes (sql, params) and turns a non-2xx answer into Err (Error::sqlstate() gives the code):
let changed: u64 = db.execute("insert into items (id, name) values ($1, $2)", &sql_params![1, "shoe"]).await?;
let name: Option<SqlValue> = db.query_scalar("select name from items where id = $1", &sql_params![1]).await?;
let rows = db.sql("select id, name from items where id = $1", &sql_params![1]).await?; // also sql_stale, sql_stale_min_lsn
// Each SqlResult also offers `.first_row()` and `.scalar()`.

// SQL put together at run time: text comes only from literals, values are bound (also .ident(name), .append(fragment), ::all, ::any).
let mut sql = ldp_client::SqlFragment::new("select id from items where id > ").bind(0);
if let Some(name) = &name_filter { sql = sql.push(" and name = ").bind(name); }
let rows = db.sql(&sql.text(), sql.params()).await?;

// Full raw answer when you need the write's LSN (SqlAnswer { status, session, lsn, results, error }; not checked):
let a = db.sql_query("insert into items (id, name) values ($1, $2)", &sql_params![1, "shoe"]).await?;
if !a.is_success() { return Err(ldp_client::sql_error(&a).into()); }
let s = db.sql_stale_min_lsn("select name from items where id = $1",
    &sql_params![1], a.lsn.unwrap_or(0)).await?;              // read-your-writes on a replica
for row in &s[0].rows { let name = row[0].as_str(); }

// Transactions (serializable; automatic 40001 OCC retry + auto-rollback on error; works with raw SQL and `query!` macros):
// BEGIN is deferred and piggybacked onto the first statement (saving 1 RTT).
// `tx.session()` returns `TxSession::{Idle, Starting, Open(id), Closed}`.
// Parallel initial calls before the first statement completes fail fast; once `Open`, parallel calls pipeline on the server.
db.transaction(|tx| async move {
    tx.execute("update accounts set balance = balance - $1 where id = $2", &sql_params![100, 1]).await?;
    tx.execute("update accounts set balance = balance + $1 where id = $2", &sql_params![100, 2]).await?;
    // `tx.sql(...)` returns `Vec<SqlResult>`, and `tx.query_scalar(...)` returns `Option<SqlValue>`.
    Ok(())
}).await?; // also db.transaction_with(TransactionOptions { retries, backoff }, …)

// Or manual session control (on Error::Conflict / 40001, rerun the whole transaction):
let tx = db.begin().await?;
tx.execute("update accounts set balance = balance - $1 where id = $2", &sql_params![100, 1]).await?;
tx.commit().await?;                              // or tx.rollback()

// Cross-database read-only SQL across sibling databases in this namespace (@db.table):
let cross = db.sql_stale("select o.id, u.name from @orders.orders o join @users.profiles u on u.id = o.user_id", &[]).await?;

// Large results: sql() / sql_query() transparently reassemble chunked responses (> 4 MiB, including oversized single rows).
// Use sql_stream* when you want bounded client memory or early cancellation (dropping / .cancel() sends SQL_CANCEL):
let mut stream = db.sql_stream("select id, body from big", &[], None).await?; // also sql_stream_stale*
while let Some(batch) = stream.next_batch().await? {
    for row in batch.rows { /* ~512 KiB row batches */ }
}

// Inspect outbox / CREATE SYNC state and await drain without polling (`follow(true)` traces downstream hops up to depth 3):
let outbox = db.outbox_status().await?;
let syncs = db.syncs_status().await?;
db.wait_outbox(&WaitOutboxOptions::new().lsn(outbox.lsn).follow(true).timeout_ms(5_000)).await?;
db.wait_sync("products_sync", &WaitSyncOptions::new().lsn(outbox.lsn).follow(true)).await?;
```

`SqlValue`: `Null`, `Bool`, `Int(i64)`, `Float(f64)`, `Text` (also decimals,
times, uuids, intervals; untyped text parameters take the type their place
needs), `Bytes`, `Json` (json as text), `Date(i32)` (days since 1970-01-01),
`Timestamp(i64)` / `TimestampTz(i64)` (µs since 1970-01-01), and
`Array(Vec<SqlValue>)`. `sql_params![...]` accepts `i32`, `i64`, `f64`, `bool`,
`&str`, `String`, `&String`, `Option<T>`, and `Vec<T>`. `sql_error(&answer)` maps status to `Error` (409 →
`Conflict`, 503 → `Unavailable`, …).

### Typed queries (compile-time checked)

Like sqlx: macros check SQL, parameter types, column types and nullability
against a dev server (or an offline cache) at compile time.

```toml
# ldp.toml at the crate or workspace root. LDP_SEEDS, LDP_NAMESPACE, LDP_TOKEN and
# LDP_DATABASE (in the environment, .env.local or .env) override it; the macros
# reach the node with the connection string (LDP_SEEDS, `host:7423?pin=…`), no URL.
namespace = "shop"
token = "ldp_dev_…"
database = "main"
migrations = "./migrations"
cache = ".ldp/queries.json"
```

```rust
use ldp_client::{query, query_as, query_scalar, query_file};

let db = client.default_db()?;
let row = query!("select id, email, bio as \"!\" from users where id = $1", user_id)
    .fetch_one(&db).await?;                     // row.id, row.email, row.bio
let users = query_as!(User, "select id, email from users where active = $1", true)
    .fetch_all_stale(&db).await?;               // *_stale only compiles for read-only SQL
let n: i64 = query_scalar!("select count(*) from users").fetch_one(&db).await?;
let maybe = query!("select id from users where email = $1", email).fetch_optional(&db).await?;
let affected = query!("update users set bio = $1 where id = $2", "hi", user_id).execute(&db).await?;
let inv = query!(db = "billing", "select id, total from invoices where org_id = $1", org).fetch_all(&client.db("billing")).await?;
let active = query_file!("queries/active_users.sql", true).fetch_all(&db).await?; // `-- @db: x` header optional

let tx = db.begin().await?;                     // SqlTx implements the executor too
query!("insert into users (email) values ($1)", "a@example.com").execute(&tx).await?;
tx.commit().await?;

// Optional batch streaming for very large typed results (fetch_all is still the recommended default):
let mut batches = query_as!(User, "select id, email from users").fetch_stream(&db).await?;
while let Some(rows) = batches.next_batch().await? { /* Vec<User> per ~512 KiB batch */ }
```

Also `fetch_*_stale_min_lsn(&db, lsn)` and `fetch_stream_stale*`. Column annotations: `col as :i32`
(keep name, change type), `col as "!"` / `"?"` (force non-null / nullable),
`col as "name?: i32"`, `meta as :Json<Meta>` (feature `json`).

Before compiling queries that use new tables, apply migrations (a
`Migrator`, below): the macros check against the real schema. For CI without
a server: `LDP_PREPARE=1 cargo check` locally (writes `.ldp/queries.json`,
commit it), then `LDP_OFFLINE=1 cargo build`.

### Migrations

A folder of paired `NNN_name.up.sql` + `NNN_name.down.sql` files (rules in
[sql.md]({{base}}/sql.md#migrations)), embedded at compile time (or read at runtime with
`ldp_client::migrate::load_sql_dir`). Run them at startup, or from a small
binary of your own (`src/bin/migrate.rs`) when you want a separate step:

```rust
use ldp_client::migrate::Migration;
static MIGRATIONS: &[Migration] = ldp_client::migrations!("./migrations");

// Default scope ("default"):
let report = client.migrator("main", MIGRATIONS).lock_wait(Duration::from_secs(30)).up().await?;
let status = client.migrator("main", MIGRATIONS).status().await?;
client.migrator("main", MIGRATIONS).allow_destructive_down(false).down(1).await?; // down_to("1"), down_all()

// Multiple independent scopes sharing one database (e.g. "service" and "management"):
client.migrator("main", SERVICE_MIGRATIONS).scope("service").up().await?;
client.migrator("main", MGMT_MIGRATIONS).scope("management").up().await?;
```

## Provisioning containers (explicit admin bootstrap only)

Keep durable container provisioning (KV stores, queues, databases, search catalogs)
strictly separate from normal application runtime code. Define a shared
`Provision` manifest once, run it in an explicit bootstrap command or deploy
hook using `Client::connect_admin_from_env()` (reads `LDP_ADMIN_TOKEN`, never
falling back to `LDP_TOKEN`) and `admin.admin().provision(containers())`, and
pass the same manifest to `Setup::from_provision(&containers())` on your
`read_write` runtime client:

```rust
use ldp_client::{
    CatalogSpec, Client, DatabaseSpec, KvStoreSpec, Provision, QueueSpec, ReadReplicas, Setup, WhenFull,
};

// Shared container manifest (single source of truth):
pub fn containers() -> Provision {
    Provision::new()
        .database("main", DatabaseSpec::new().tolerance(2).read_replicas(ReadReplicas::All)) // .backup(false) opts out
        .catalog("storefront", CatalogSpec::new().read_replicas(ReadReplicas::All))
        .kv_store("sessions", KvStoreSpec::new().memory().ttl(Duration::from_secs(900)).when_full(WhenFull::Evict))
        .queue(
            "mail_jobs",
            QueueSpec::new(["jobs.mail.>"]).ack_wait(Duration::from_secs(60)).max_deliveries(5).dead_letter_subject("dlq.mail"),
        )
}

// Explicit bootstrap step (dev / staging / prod deploy — reads LDP_ADMIN_TOKEN):
// Each Applied* entry reports ResourceOutcome::Created | Updated | Unchanged.
// Conflicting immutable settings (tier, latest_per_subject) return Error::Conflict.
let admin_client = Client::connect_admin_from_env().await?;
let prov = admin_client.admin().provision(containers()).await?;

// Runtime app code (read_write LDP_TOKEN): reuse the same manifest without calling admin APIs
let client = Client::connect_from_env().await?;
client.setup(Setup::from_provision(&containers()).migrations("main", MIGRATIONS)).await?;

// Any role (read_only+): inspect single containers or list all
let db_info = client.get_database("main").await?; // Option<DatabaseInfo> (also get_kv_store, get_queue, get_catalog)
let kvs = client.list_kv_stores().await?;
let queues = client.list_queues().await?;
let dbs = client.list_databases().await?; // each DatabaseInfo carries `backup: bool`
let catalogs = client.list_catalogs().await?;
let deleted: bool = admin_client.admin().delete_kv_store("sessions").await?; // false if already absent
let cat_deleted: bool = admin_client.admin().delete_catalog("storefront").await?;
```

## Search

Native binary protocol (`T_SEARCH_REQ` / `T_SEARCH_RESP` / `T_SEARCH_CHUNK`),
0-hop routed per catalog across serving search nodes with zero-copy stored
document JSON passthrough when unprojected:

```rust
use bytes::Bytes;
use ldp_client::{
    CollectionSpec, FacetSpec, FieldSpec, LinkSpec, MultiSearchItem, ResourceOutcome,
    SearchFilter, SearchParam, SearchQuery, WaitReadyOptions, diff_collection_schema,
};

// Catalog `storefront` is provisioned once by an admin; collections are read_write
// (or declare them in client.setup(Setup::new().collection(...))):
let products = client.catalog("storefront").collection("products");
let spec = CollectionSpec::new([
    FieldSpec::new("title", "text").required(),
    FieldSpec::new("brand", "keyword").facet(),
    FieldSpec::new("price", "float").sort().facet(),
    FieldSpec::new("createdAt", "timestamptz").sort().facet(),
]);
let diff = products.diff_schema(spec.clone()).await?; // read_only non-mutating SchemaDiff
let applied = products.ensure(spec.clone()).await?;
products.wait_ready(&WaitReadyOptions::new()).await?; // poll until !info.reindexing
let info = products.info().await?;                    // Option<CollectionInfo>
let _local_diff = diff_collection_schema(info.as_ref(), &spec);

// Documents
let stored: Bytes = products.upsert(r#"{"id":"1","title":"Red shoe","brand":"acme","price":59}"#).await?;
let doc: Option<Bytes> = products.get("1").await?;
let updated: Bytes = products.patch("1", r#"{"price":49}"#).await?;
let imported = products.import(vec![
    Bytes::from_static(br#"{"id":"2","title":"Blue boot","brand":"zeta","price":89}"#),
]).await?;                                           // Vec<ImportItemResult { ok, id, error }>
let deleted: bool = products.delete("2").await?;
let removed: u64 = products.delete_where(Some("price < $1"), &[SearchParam::from(10)], None, &[]).await?;

// Structured SQL-like search with disjunctive facets (and optional cross-catalog link)
let q = SearchQuery::new()
    .q("shoe")
    .query_by(["title"])
    .filter("price < $1")
    .param(100)
    .sort(["price asc"])                             // also "random()", "random('seed')", or "random('seed', field)"
    .facet(FacetSpec::new("brand").selected(["acme"]).limit(20))
    .link(LinkSpec::new("crm", "sellers", "sellerId").as_field("seller").fields(["name"]))
    .limit(20);
let res = products.search(&q).await?;                // res.found, res.hits (hit.document: Bytes), res.facets

// Filters from user input: SearchFilter binds values and takes text only from literals; never format! a filter.
let filter = SearchFilter::all([
    Some(SearchFilter::new("tenantId = ").bind(tenant_id)),
    max_price.map(|p| SearchFilter::new("price < ").bind(p)),
].into_iter().flatten()).expect("has the tenant");
let mine = products.search(&SearchQuery::new().q(user_text).query_by(["title"]).filter_bound(filter)).await?;
// products.delete_matching(filter); query.bound_text(fragment) for a sort key or a join/include `where`

// Multi-search across catalogs, collections, or namespaces in one round trip
let batch = client.multi_search(vec![
    MultiSearchItem { namespace: None, catalog: "storefront".into(), collection: "products".into(), query: q },
]).await?;

// Read a whole collection of any size, as it is now: page by id in a snapshot until a page is empty
let snap = client.catalog("storefront").snapshot().await?;
let mut last = String::new();
loop {
    let page = snap.search("products",
        &SearchQuery::new().filter("id > $1").param(last.as_str()).sort(["id"]).limit(5000)).await?;
    let Some(tail) = page.hits.last() else { break };
    last = serde_json::from_slice::<serde_json::Value>(&tail.document)?["id"].as_str().unwrap_or_default().into();
}
snap.close().await?;
```

Schema types, `where` grammar, correlated nested `json[]`, intra-catalog joins,
cross-catalog links, disjunctive facets, vector and geo search:
[search.md]({{base}}/search.md).

## Delayed messages and schedules

```rust
use ldp_client::{DelayOptions, Missed, ScheduleSpec};

// Published by the cluster later (at most 30 days), like publish_stored, with header `ldp-tick` (UTC RFC 3339)
let d = client.publish_delayed("reminders.send", r#"{"user":7}"#, DelayOptions {
    delay: Duration::from_secs(900),   // or .at(Timestamp::now() + ...) / SystemTime / jiff::Timestamp
    msg_id: "reminder_7".into(),       // replaces one waiting with this id
    ..Default::default()
}).await?;                             // d.at (Timestamp), d.replaced
client.publish_after("jobs.retry", Duration::from_secs(30), "x").await?;
client.cancel_delayed("reminder_7").await?;   // true if it was waiting

// Read-write token. Fires once per tick across the cluster (headers ldp-tick, ldp-schedule)
client.schedule("cleanup").ensure(ScheduleSpec::every("jobs.cleanup", Duration::from_secs(300))
    .payload(r#"{"job":"cleanup"}"#).header("content-type", "application/json")).await?;
client.schedule("report").ensure(ScheduleSpec::cron("reports.daily", "0 6 * * mon-fri")
    .timezone("Europe/Stockholm").missed(Missed::Latest)).await?;
client.schedule("cleanup").info().await?; // Option<ScheduleInfo>
client.list_schedules().await?;        // next_at, fired, missed_ticks, last_fired_at, created_at, last_error
client.schedule("cleanup").pause().await?; client.schedule("cleanup").resume().await?;
client.schedule("cleanup").run().await?; // publish now
client.schedule("cleanup").delete().await?;
```

## Locks

```rust
use ldp_client::{LockMode, LockOptions};

if let Some(lock) = client.lock("nightly_report", LockMode::write(), LockOptions {
    lease: Duration::from_secs(15), wait: Duration::from_secs(5), owner: "worker-1".into(),
}).await? {
    let token = lock.token();      // fencing token: pass it to what you write
    if lock.is_lost() { /* lease ran out: stop */ }
    lock.release().await?;         // dropping also releases (in the background)
}
// Shorthands: client.lock_write(name, wait), client.lock_read(name, wait),
// client.lock_writers(name, max_writers, wait)
```

`LockMode::read()` shares with other readers. `LockMode::write()` is one
writer at a time, and `LockMode::writers(n)` lets up to `n` writers hold
the lock at once, a counting lock that caps parallel work; a reader has no
`max_writers`, so the mix cannot be written. Every writer of a lock names the
same number while any writer holds or waits for it; another gives
`Error::Conflict` (`max_writers_mismatch`).

When one process holds many locks (for example virtual actor shards), open a
**lock session** so one background heartbeat renews all of them and closing
the session releases them together:

```rust
use ldp_client::{LockMode, LockSessionOptions};

let session = client.lock_session(LockSessionOptions {
    lease: Duration::from_secs(15), owner: "node-a".into(),
}).await?;
if let Some(shard) = session.lock("actors/shard/0", LockMode::write(), Duration::ZERO).await? {
    // shard.token(), shard.is_lost() (flips true if the session expires)
}
let shards = client.list_locks(Some("actors/shard/")).await?; // works with read_only tokens too
session.close().await?;            // releases every lock in this session in bounded batches
```

## Actors (feature `actors`)

Virtual actors built into the client (`features = ["actors"]`): one
single-threaded, stateful instance per id, hosted on whichever process holds
its shard and moved on failover. Rust and Bun hosts and callers interoperate
(one wire contract), so a Rust worker can host actors a Bun app calls. For
durable kinds an administrator creates `actor_mailboxes` (queue, subjects
`actors.v1.q.>`) once, or adds `.queue("actor_mailboxes",
actors::mailbox_queue_spec())` to the provision manifest; a host with durable
kinds refuses to start without it. JSON on the wire is camelCase: put
`#[serde(rename_all = "camelCase")]` on request and reply types shared with
Bun.

The host does placement, one turn at a time per id, idle deactivation and
reminders; state is yours. Register each kind with an activation closure that
captures what you load state with, and write state back in `handle` (or
`flush`) with `ctx.fencing_token()`, so a host that lost the shard is refused:

```rust
use ldp_client::actors::{Actor, ActorCtx, ActorError, ActorHost, ActorMode, ActorOptions, ActorRef, Reply};
use ldp_client::{sql_params, sqlwire::SqlValue, DatabaseHandle};

// One const per kind: register it on the host and connect it to call it.
// define() checks the kind name at compile time.
const COUNTERS: ActorRef<Add, Total> = ActorRef::define("counters");

// create table counters (id text primary key, total bigint not null, fencing_token bigint not null)
struct Counter { db: DatabaseHandle, total: i64 }

impl Counter {
    async fn load(db: DatabaseHandle, ctx: ActorCtx) -> Result<Self, ActorError> { // first request, or after idle
        let total = match db.query_scalar("select total from counters where id = $1", &sql_params![ctx.id()]).await? {
            Some(SqlValue::Int(n)) => n,
            _ => 0,
        };
        Ok(Counter { db, total })
    }
}

impl Actor for Counter {
    type Req = Add;      // Deserialize
    type Res = Total;    // Serialize
    async fn handle(&mut self, ctx: &ActorCtx, req: Add) -> Result<Reply<Total>, ActorError> {
        self.total += req.by;
        let written = self.db.execute(
            "insert into counters (id, total, fencing_token) values ($1, $2, $3)
             on conflict (id) do update set total = excluded.total, fencing_token = excluded.fencing_token
             where counters.fencing_token <= excluded.fencing_token",
            &sql_params![ctx.id(), self.total, ctx.fencing_token() as i64],
        ).await?;
        if written == 0 { return Err(ActorError::Fenced); }  // a newer owner wrote: give the shard up
        Ok(Reply::Send(Total { total: self.total }))
    }
    // async fn flush(&mut self, ctx: &ActorCtx) -> Result<(), ActorError>  // write-behind kinds
}

let db = client.db("main");
let host = ActorHost::new(client.clone())
    .register(&COUNTERS, ActorMode::Live, move |ctx| Counter::load(db.clone(), ctx))
    // .register(&CARTS, ActorMode::Durable, ..)       // also call_durable (stored mailbox)
    // .register(&TICKETS, ActorMode::WriteBehind { flush_interval, batch_size }, ..)
    //   -> Ok(Reply::SendAfterFlush(reply)) and implement flush; replies go out after flush succeeds
    // .register(&X, ActorOptions::new(mode).idle_timeout(d), ..)  // default idle: 5 min
    .start()
    .await?;                                           // checks the mailbox queue; or .run(shutdown).await?
let counters = COUNTERS.connect(&client);              // ConnectedActor
let total = counters.call("c1", &Add { by: 2 }).await?;                    // retries while a shard moves
counters.call_durable("c1", &format!("add:{req_id}"), &Add { by: 1 }).await?; // call_durable_timeout(.., d) too
host.stop().await;                                     // finishes turns, flushes, releases shards
```

`ActorCtx` has `client()`, `kind()`, `id()`, `shard()`, `fencing_token()`,
`is_lost()`, `spawn_background(|stop| ...)` (cancelled and awaited before
`on_deactivate` and `flush`), `touch()` (resets idle timer), `deactivate()`,
`is_draining()` / `wait_draining()`, and `schedule_reminder(name, delay, &payload)` /
`cancel_reminder(name)` (scheduling a name again replaces it; use one to
expire idle state: the actor deletes its own row when it fires). Implement
`on_deactivate(&mut self, ctx, reason)` for cleanup even when fenced or failed;
use `ActorOptions::new(mode).no_idle_timeout()` to disable auto-idle, and
`kv.put_fenced(..., ctx.fencing_token()).await?` inside `handle`/`flush` to
auto-convert `Error::Fenced` into `ActorError::Fenced`.
`RunningActorHost` exposes `begin_drain()` (sheds empty shards immediately,
active shards as actors deactivate), `wait_drained(timeout)`, and `active_actors()`;
hosts cooperatively rebalance shards across healthy hosts by default (empty shards first).
`ActorError::Failed` is answered to the caller as `CallError::Failed` and
deactivates the actor; `ActorError::Fenced` gives the shard up. A
`call_durable` timeout does not mean the command is lost: it stays stored and
runs once; read its effect instead of calling again with a new command id. The contract
is in `ldp/docs/actors-workflows.md`.

## Workflows (feature `workflows`)

Durable workflows built into the client (`features = ["workflows"]`): an
async function whose steps are remembered in SQL, so a run survives crashes,
sleeps for up to 100 years and waits for signals. Rust and Bun workers and
callers interoperate. An administrator creates the wake queue `wf_wake`
(subjects `wf.v1.wake.>`, `--latest-per-subject`) once, or adds
`.queue("wf_wake", workflows::wake_queue_spec())` to the provision manifest
(a worker refuses to start without it); setup applies the
`_workflows` schema (or copy `workflows::migrations()` into your own).

```rust
use ldp_client::workflows::{self, WfCtx, WfError, WorkflowRef, WorkflowWorker};

client.setup(Setup::new().queue("wf_wake").migration(workflows::migration_setup("main"))).await?;

const ORDER: WorkflowRef<OrderInput, OrderOutput> = WorkflowRef::define("order"); // register and connect

async fn order(ctx: WfCtx, input: OrderInput) -> Result<OrderOutput, WfError> {
    let charge: String = ctx.step("charge", || charge(&input, ctx.idempotency_key("charge"))).await?; // once
    ctx.step_tx("reserve", |tx| async move { tx.execute("update stock set n = n - 1", &[]).await?; Ok(()) }).await?;
    let approval: Approval = ctx.wait_signal("approved").await?;           // WfError::Suspended until signalled
    ctx.sleep("cancel_window", Duration::from_secs(600)).await?;            // SQL timer, database time
    let claim: Option<Claim> = ctx.wait_signal_or_timeout("claim", Duration::from_secs(90 * 86_400)).await?;
    // Err(WfError::Failed(..)) fails the run; WfError::Retry (and ldp Errors via ?) retry with backoff
    Ok(OrderOutput { charge })
}

let worker = WorkflowWorker::new(client.clone())
    .database("main")
    .register(&ORDER, order)                      // checked against ORDER's input and output types
    .start()
    .await?;                                     // errs until the schema and wake queue exist; or .run(shutdown).await
let orders = ORDER.connect(&client).database("main");
db.transaction(|tx| async move { orders.start_in(&tx, "o1", &input).await }).await?; // wakes after commit
orders.signal("o1", "approved", &Approval { by: "ada".into() }).await?;     // signal_in(&tx, ..) too
let run = orders.get("o1").await?;               // Option<WorkflowRun { status, input, output, error }>
orders.cancel("o1", "customer").await?;          // get_in / cancel_in(&tx, ..) too
worker.stop().await;
```

Workflow code reruns from the top on every wake: keep side effects, and
anything that must stay the same across reruns (time, random ids), in steps.
Step keys are unique per run (a reused key fails the attempt; in a loop
include the index). Always propagate `WfError::Suspended` and `WfError::Fenced` with `?`, and use
camelCase serde on types shared with Bun. `WfCtx` has no database or client
handle on purpose: domain SQL goes in `step_tx`. Runs are fenced with the run
lock's token (`ctx.fencing_token()`): a worker that lost the lock stops at its
next step and can no longer write the run. The contract is in `ldp/docs/actors-workflows.md`.

## OpenTelemetry & `tracing`

`ldp-client` emits `tracing` spans (`otel.kind = "client"`) at `info` level for `ldp_client::sql`, `ldp_client::search`, `ldp_client::lock`, `ldp_client::timer`, and `ldp_client::admin`, and at `debug` level for high-frequency `ldp_client::kv`, `ldp_client::queue`, and `ldp_client::pub` (opt in via `ldp_client::kv=debug,ldp_client::queue=debug,ldp_client::pub=debug`). To attach raw SQL text as `db.query.text` (off by default) and propagate W3C `traceparent` / `tracestate` over the binary protocol (`FEAT_TRACE`) to a server exporting via `--otlp-endpoint`, configure `Options::trace_context` (zero dependency lock-in; works with any `opentelemetry` / `tracing-opentelemetry` version):

```rust
use ldp_client::{Client, Options, TraceContext};

let opts = Options::from_env()?
    .record_sql_text(false) // true to record `db.query.text` on `ldp_client::sql` spans
    .trace_context(|| {
        use opentelemetry::trace::TraceContextExt;
        use tracing_opentelemetry::OpenTelemetrySpanExt;
        let cx = tracing::Span::current().context();
        let sc = cx.span().span_context().clone();
        TraceContext::from_parts(
            sc.trace_id().to_bytes(),
            sc.span_id().to_bytes(),
            sc.trace_flags().to_u8(),
            None,
        )
    });
let client = Client::connect(opts).await?;
```

When `trace_context` is unset or returns an unsampled (`-00`) context, no `T_TRACE` frames are emitted and server hot paths stay on zero-copy/batched fast paths.

## Testing with `ldp_client::testing` (or in-process `ldp::sim::Simulator`)

Enable the `testing` feature on `ldp-client` in `[dev-dependencies]` to start or attach to `ldp simulate` — automatically using a local `ldp` binary if found (`LDP_BIN` / `PATH`) or an ephemeral Docker container (`ghcr.io/lowercase-ab/ldp:{{version}}`), or attaching when `LDP_SIM_URL` is set (check availability with `is_sim_available()` / `SimHarness::is_available()`):

```rust
use std::time::Duration;
use ldp_client::testing::{is_sim_available, FaultRule, SimHarness, SimOptions};

if !is_sim_available() { return Ok(()); }              // or SimHarness::is_available()

let mut sim = SimHarness::use_sim(
    SimOptions::new("shop")
        .database("main")
        .frozen(true)
        .provision(containers())
        .setup(Setup::from_provision(&containers()).migrations("main", MIGRATIONS)),
).await?;

let client = sim.connect_client().await?;           // real ldp_client::Client over pinned TLS
let env_vars = sim.env();                           // LDP_SEEDS, LDP_NAMESPACE, LDP_TOKEN, LDP_DATABASE, ...
sim.clock_advance(Duration::from_secs(60)).await?;
sim.evict_kv_all("cache", false).await?;
sim.fail_next(FaultRule::sql_conflict("main")).await?;
// Note: `unavailable` with `.times(1)` is retried transparently by the client; omit `.times(1)` (or use `FaultKind::Unknown`) to test unretried error mapping.
sim.reset(false).await?;                            // <1ms clean slate + re-applies provision/setup
let iso = sim.isolated_namespace("orders", Some(containers()), None).await?;
```

`sim.ui_url()` is the web UI on the simulator's HTTP port (no sign-in): print it to look at and change the data by hand (SQL editor, KV stores, queues, search).

Inside the `ldp` workspace itself, `ldp::sim::Simulator` is also available in-process.
