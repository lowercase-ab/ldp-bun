# LDP from Bun (Tier 1)

Part of the LDP skill ([SKILL.md]({{base}}/SKILL.md) explains the concepts;
read it first). This is the Bun-native client: binary protocol over
`Bun.connect()`, zero dependencies, every LDP feature. Requires **Bun >= 1.5**.

## Install

Nothing is published to npm; install the repository at the server's release tag:

```bash
bun add github:lowercase-ab/ldp-bun#v{{version}}
```

```ts
import { connect, connectHttp } from 'ldp';   // Bun runtime: binary TCP client; browser bundles: HTTP only
import { connect } from 'ldp/bun';            // explicit Bun client (use in Vite / SolidStart / Next SSR when the "bun" export condition isn't active)
import { connectHttp } from 'ldp/http';       // explicitly the HTTP data-port client
import { defineActor } from 'ldp/actors';      // opt-in virtual actors (see Actors)
import { defineWorkflow } from 'ldp/workflows'; // opt-in durable workflows (see Workflows)
```

The `"browser"` export condition gives browser bundles `connectHttp` only;
`connect()` there rejects with `EnvironmentError`. If your server code imports
from `'ldp/bun'` instead of `'ldp'`, set `module = "ldp/bun"` under `[bun]` in
`ldp.toml` so `ldp-bun types` augments the same module specifier.

`bunx ldp-bun skill export [dir]` (default `.claude/skills/ldp`) refreshes this
skill from the configured node, from `--sim`, or offline via `--bundled` (also
the automatic fallback when no node is configured or reachable; no `ldp` binary
needed).

## Connect & app startup (`read_write` token)

```ts
import { connect, connectFromEnv, type Client, type SqlExecutor } from 'ldp';

// 1. Direct connection from LDP_SEEDS / LDP_NAMESPACE / LDP_TOKEN / LDP_DATABASE:
await using client = await connectFromEnv({ name: 'orders-service', logger });
// Or explicit options (`seeds` accepts a connection string or string[]):
await using explicit = await connect({
  seeds: process.env.LDP_SEEDS!,         // host:7423,host2:7423?pin=…
  namespace: 'shop',
  token: process.env.LDP_TOKEN!,         // read_write token (not admin)
  database: 'main',                      // optional default for client.db()
  name: 'orders-service',                // shown in server logs
  logger,                                // pino/console-compatible (wires onStatus + onError)
});

// 2. Declarative startup (fails fast with `ldp admin` commands if containers are missing,
//    then applies migrations, collections, and schedules using the read_write token):
await client.setup({
  databases: ['main'],
  catalogs: ['storefront'],
  kvStores: ['sessions'],
  queues: ['mail_jobs'],
  migrations: [{ database: 'main', dir: './migrations' }],
  collections: [ProductSchema],                                         // or { catalog: 'storefront', collection: ProductSchema } / { catalog, name, spec }
  schedules: [{ name: 'cleanup', spec: { subject: 'jobs.cleanup', everyMs: 300_000 } }],
});

export const db = client.db();

// Repository helpers accept `exec: SqlExecutor = db` so they work standalone AND inside tx:
export const findUser = (id: number, exec: SqlExecutor = db) =>
  exec.queryOne(sql(`select id, email from users where id = $1`), [id]);
```

One client serves one namespace; connect and run `client.setup(...)` once at
startup, then share the live `Client` (and handles like `client.db()`,
`client.kvStore(...)`, `client.catalog(...)`) across the app. It reconnects and
re-subscribes automatically. Connect errors: `RefusedError` (credentials / no
access), `RateLimitedError`, `IncompatibleVersionError`, `UnreachableError`.

### Dev-mode HMR (Vite / SolidStart / Next / `bun --hot`)

In dev servers that re-evaluate modules on hot reload, stash the connected
`Client` on `globalThis` once at startup so reloads reuse the same TCP
connection across **all** surfaces (SQL, KV stores, search, queues, locks) without
leaking sockets or repeating `await ready()` in handlers:

```ts
// src/lib/ldp.ts
import { connectFromEnv, type Client } from 'ldp';

const g = globalThis as typeof globalThis & { __ldpClient?: Client };

export const ldp: Client =
  g.__ldpClient ??
  (await (async () => {
    const c = await connectFromEnv({ name: 'web-app', database: 'main' });
    await c.setup({ /* containers, migrations, collections, schedules */ });
    if (process.env.NODE_ENV !== 'production') g.__ldpClient = c;
    return c;
  })());

export const db = ldp.db();
export const products = ldp.catalog('storefront').collection('products');
```

## Subjects: pub/sub and request/reply

```ts
import { LdpHeaders } from 'ldp';

// Payloads accept Uint8Array / ArrayBuffer / string (raw bytes), or plain objects/arrays
// (auto-stringified with content-type: application/json if unset).
client.publish('orders.eu.created', { orderId: 1 });    // fire-and-forget, sync return
client.publish('orders.eu.created', 'raw text', {
  headers: { 'x-trace': 'abc' },                        // or new LdpHeaders().with(...)
});
await client.flush();                                   // wait until the server processed everything sent

// Callback…
client.subscribe('orders.*.created', (msg) => console.log(msg.subject, msg.json()));
// …or async iterator / recv(); `using` unsubscribes at scope end.
using sub = client.subscribe('orders.>');
for await (const msg of sub) {
  msg.subject; msg.payload; msg.text(); msg.json<T>(); msg.header('content-type'); msg.reply;
}

// Request/reply: responders answer on msg.reply.
// Fails immediately with NoRespondersError if nobody listens and no queue collects the subject.
client.subscribe('prices.get', (msg) => msg.respond(`price of ${msg.text()}`));
const answer = await client.request('prices.get', 'apples', { timeoutMs: 2000 });
// Durable request/reply: stored into collecting queues and waits for a reply on the inbox
const durableAnswer = await client.requestStored('actors.s.1.ping', { id: 1 }, { msgId: 'req_1', timeoutMs: 5000 });
```

```ts
import { subject } from 'ldp';
client.subscribe(subject`users.${userId}.>`, onEvent); // throws unless userId is exactly one token ('*', 'a.b', '' …)
```

`*` matches one token, `>` the rest (last token only). Subscriptions only see
messages published while they exist.

## Queues

Queues are created by an admin and collect subjects. Publish **stored** to be
sure the message is kept:

```ts
const { queues, reached } = await client.publishStored('jobs.mail', { orderId: 77 }, {
  msgId: 'order_77',   // idempotent: retried on uncertain outcomes; replaces a kept message with this id
  sync: false,         // true: fdatasync on every in-sync replica before answering
});
// queues === 0 means no queue collects this subject (probably a missing queue or a typo).
// Without msgId, a disconnect mid-request throws UnknownError (never silently duplicated).

// Optional .filter('jobs.mail.eu.>') binds a wildcard filter to this consumer name (fixed on creation;
// a mismatched filter throws QueueError with .conflict). .fromNew() skips existing messages on first create.
const workers = client.queue('jobs').consumer('mail_workers').filter('jobs.mail.>').batch(64);
for await (const d of workers) {          // or: await workers.next() / await workers.poll(5000) (null on timeout)
  if (d.kind === 'missed') { console.warn(`retention dropped ${d.from}..=${d.to}`); continue; }
  const m = d.message;                    // seq, subject, payload, headers, deliveries, reply, text(), json()
  try {
    using _lease = workers.keepAlive(m.seq, { leaseMs: 30_000 }); // auto-extends every lease/3 until disposed (or lease.stop())
    await workers.extend([m.seq], { leaseMs: 60_000 }); // extend lease during long work (max 1h; 0 resets to ackWait)
    await handle(m.json());
    await workers.ack([m.seq]);           // ack after the work; unacked messages redeliver after ackWait
  } catch {
    await workers.nack([m.seq], { delayMs: 5_000 });    // retry after 5s (default 0 = immediate; max 15m)
  }
}
```

Acks, nacks, and extends take arrays (operate on many sequences at once).
`ackSync` / `{ sync: true }` persists the floor with `fdatasync` before answering.

```ts
// Queue inspection, purge, DLQ requeue, live metrics & consumer controls:
const queues = await client.listQueues(); // live messageCount, bytesUsed, activeConsumers, pendingCount, consumers[] lag
const dlq = client.queue('dlq_mail');
const { messages } = await dlq.peek({ fromSeq: 1n, limit: 50 });       // also dlq.get(seq) (read_only OK)
for (const m of messages) {
  // m.time is Date (UTC)
  const meta = parseDeadLetterHeaders(m.headers);                      // originQueue, consumer, subject, seq, deliveries, msgId
}
await dlq.requeue({ seqs: [messages[0]!.seq], delete: true });         // or dlq.requeueAll({ consumerFilter, limit, delete })
await dlq.delete([1n]);
await dlq.purge({ beforeSeq: 100n, limit: 500 });                      // bounded purge (over HTTP, pass `all: true` if unfiltered)
await client.queue('jobs').setControls('mail_workers', {
  paused: false,
  rateLimit: { max: 50, perMs: 1000, burst: 100 },
  maxInFlight: 32,
});                                                                    // pause/resume/rateLimit helpers also exist
await client.queue('jobs').consumer('old_workers').delete();              // idempotent
```

## KV stores

```ts
const users = client.kvStore('users');          // must exist (created by an admin)

const v = await users.put('users/42', { name: 'Ada' }, {
  ttlSecs: 3600,          // seconds; 0 = never; omitted = the KV store's default
  // expect: 0n       // create-only; expect: someVersion for compare-and-set
});                   // → bigint version
await users.put('users/42', { name: 'Ada Lovelace' }, { expect: v });  // KvError with .conflict if it moved
await users.putFenced('rooms/r1', stateBytes, lock.token);             // header-guarded CAS (ldp-fencing-token); FencedError (.fenced, .stored, .token); also putFencedSync

const e = await users.get('users/42');        // strong read (leader) → KvValue | null
e?.version; e?.time; e?.text(); e?.json<User>(); e?.header('content-type'); e?.fencingToken;
await users.getStale('users/42');             // any in-sync or read replica

const page = await users.scan({ start: 'users/', end: 'users0', limit: 100 }); // [start, end), key order
for (const { key, keyText, entry } of page.items) keyText();
if (page.more) { /* continue from the last key + '\0' */ }
await users.scanStale({ start: 'users/' });

await users.delete('users/42', { expect: v });
await users.deletePrefix('users/');          // non-empty prefix required; use users.clear() to delete all keys
await users.putSync('k', 'v');               // put + fdatasync (also deleteSync)
const { value: hits } = await users.incr('hits/home', 1, { ttlSecs: 120 }); // atomic UTF-8 i64 counter (also decr, incrSync, decrSync)

// Atomic batch: all or nothing, within one KV store (keep an index under a prefix).
await users.batch([
  { key: 'users/43', value: 'carol', expect: 0n },
  { key: 'by_email/carol@example.com', value: '43', expect: 0n },
  { key: 'users/41', value: null },  // delete
], { sync: true });
```

`KvError` has `.code` and getters `.notFound`, `.conflict`, `.full` (size
limit with `reject`), `.unavailable`, `.unknown` (outcome unknown), `.permission`.

### Publishing updates to subjects

Configure `publishTo` on a KV store to emit every `put`, `delete`, `expire`,
and `evict` to `<prefix>.<op>` through the KV shard outbox. The payload is the
raw value bytes on `put` (empty on removals), and headers carry `ldp-kv`,
`ldp-key` (or `ldp-key-base64`), `ldp-op`, `ldp-version`, and `ldp-time`.
Subscribe live (`client.subscribe('kv.products.*')`) or collect durably in a
normal queue:

```ts
import { parseKvEvent } from 'ldp';

// Bootstrap step with the admin token: the KV store publishes, a queue collects.
await adminClient.admin().provision({
  kvStores: { products: { publishTo: 'kv.products' } },
  queues: { product_events: { subjects: ['kv.products.*'] } },
});

const consumer = client.queue('product_events').consumer('search_indexer').batch(64);
for await (const ev of consumer) {
  if (ev.kind === 'missed') { await rebuildFromScan(); continue; }
  const kvEv = parseKvEvent(ev.message); // { kvStore, key, keyText(), op, version, time }; ev.message.payload/json() is raw value
  if (kvEv) await apply(kvEv, ev.message);
  await consumer.ack([ev.message.seq]);
}
```

## SQL

All SQL runs through a database handle: `client.db()` for the client's default
database (configured via `database: 'main'`) or `client.db('name')` for any
named database in the namespace.

```ts
const db = client.db('main'); // or client.db() when `database` is configured

// Raw: db.sql(query, params?, opts?) — `params` is optional (defaults to []); returns SqlAnswer
// (`results`, `session?`, `lsn?`, plus first-result helpers `rowsAffected`, `objects()`, `first()`, `scalar()`).
const count = (await db.sql('select count(*) from items')).scalar<number>();
const ins = await db.sql('insert into items (name, price) values ($1, $2) returning id', ['shoe', '49.99']);
const res = await db.sql('select id, name, price from items where price < $1', [100]);
const rows = res.objects<{ id: number; name: string; price: string }>(); // also res.first(), res.rowsAffected, res.results[i]!.first() / .scalar()

// SQL put together at run time: `bind` sends each ${value} as a parameter, nests, and skips absent conditions.
import { bind } from 'ldp';
const found = await db.sql(bind`select id, name from items where ${bind.and(
  bind`price < ${max}`,
  name !== undefined && bind`name = ${name}`,
)!}`); // no separate params; an undefined value throws (null is fine)

// Stale read (params is optional here too; pass [] when supplying opts like minLsn):
await db.sqlStale('select count(*) from items');
await db.sqlStale('select count(*) from items', [], { minLsn: ins.lsn });

// Transactions: serializable, retried on 40001 (default 3 retries). Don't do non-idempotent side effects inside.
// BEGIN is deferred and piggybacked onto the first statement (saving 1 RTT).
// `tx.session` is a discriminated union: `{ state: 'idle' | 'starting' | 'closed' } | { state: 'open'; id: string }`.
// Issuing two parallel calls before the first completes fails fast; once `open`, parallel calls pipeline on the server.
await db.transaction(async (tx) => {
  await tx.sql('update accounts set balance = balance - $1 where id = $2', [100, 1]);
  await tx.sql('update accounts set balance = balance + $1 where id = $2', [100, 2]);
}, { retries: 5 });

// Cross-database read-only SQL across sibling databases in this namespace (@db.table):
await db.sqlStale('select o.id, u.name from @orders.orders o join @users.profiles u on u.id = o.user_id');

// Large results: sql() / query() transparently reassemble chunked responses (> 4 MiB, including oversized single rows).
// Use sqlStream() / sqlStreamStale() for incremental ~512 KiB batches (breaking out or .cancel() sends SQL_CANCEL):
for await (const batch of db.sqlStream('select id, body from big')) {
  for (const row of batch.objects<{ id: number; body: string }>()) { /* ... */ }
}
```

Parameters: safe integers and `bigint` → `int`, other numbers → `float`,
strings take the type their place needs (decimal, date, uuid, timestamptz…),
`Date` → binary `timestamptz`, `Uint8Array` → bytes, arrays → binary SQL arrays
(also accepted for `json`), plain objects → `json`. Values come back as
numbers (`bigint` beyond 2^53), strings (text, decimals, `'YYYY-MM-DD'` dates,
times, uuids, intervals), `Date` (`timestamp` and `timestamptz`, millisecond
precision), booleans, `Uint8Array`, JS arrays (SQL arrays), or parsed JSON
(`json`). `SqlError` has `.code` (SQLSTATE), `.status`, `.retry` (40001),
`.unavailable`, `.unknown` (40003: commit outcome unknown).

### Typed queries (build-time checked)

With an `ldp.toml` and `ldp-bun types` (the CLI in the client package; it
describes queries over the client connection, so no `ldp` binary is needed), wrap
static SQL strings in `sql(...)` (default database) or `sql('billing', ...)`
(explicit database) and pass them to `db.query*()` / `tx.query*()`.
`ldp-bun types` and `ldp-bun migrate` automatically
read `.env` and `.env.local` (precedence: process env > `.env.local` > `.env` >
`ldp.toml`) and reach the node with `LDP_SEEDS`, so one connection string works
for the client and the CLI (no `url`):

```toml
# ldp.toml (project root) — namespace/token/database can also live in .env / .env.local
database = "main"
migrations = "./migrations"
cache = ".ldp/queries.json"

[bun]
int = "number"                    # "number" | "bigint" | "string"
include = ["src"]
out = ".ldp/queries.d.ts"
# types = "./src/db-types.ts"     # file exporting custom TS types used in `as :MyType` overrides (use a barrel file if you have several)
# module = "ldp/bun"              # set if server code imports from 'ldp/bun' instead of 'ldp'
```

```bash
bunx ldp-bun migrate up            # apply migrations first (types are checked against the real schema)
bunx ldp-bun types                 # verify every sql(...) and .sql file and generate .ldp/queries.d.ts (add it to tsconfig include)
bunx ldp-bun types --sim           # no running server needed: uses ldp simulate (binary, Docker, or LDP_SIM_URL), auto-migrating from ldp.toml
bunx ldp-bun types --watch         # while developing (add --sim to also re-migrate in memory on migration edits)
bunx ldp-bun types --prepare       # also refresh .ldp/queries.json (commit it; works with --sim too)
bunx ldp-bun types --offline --check   # CI without a server
```

```ts
import { sql, type QueryRow } from 'ldp';

const db = client.db(); // default database configured on client

// Opt-in named row type via `-- @type: Name` — keeps SQL inline next to params (no hoisting).
// Project camelCase directly with double-quoted aliases and `:MyType` overrides for CHECK-constrained
// or json columns instead of writing snake_case -> camelCase mappers or runtime enum guards:
export type UserRow = QueryRow<'UserRow'>;    // { id: number; email: string; role: UserRole; bio: string; createdAt: Date }

const user = await db.queryOne(
  sql(`-- @type: UserRow
    select id, email, role as :UserRole, bio as "!", created_at as "createdAt" from users where id = $1`),
  [42],
);
const list = await db.query(sql(`select id, email from users where active = $1`), [true]);
const maybe = await db.queryOptional(sql(`select id from users where email = $1`), [email]);
const n = await db.queryScalar(sql(`select count(*) from users`));
const changed = await db.execute(sql(`update users set bio = $1 where id = $2`), ['hi', 42]); // rows affected
await db.queryStale(sql(`select …`), [], { minLsn }); // also queryOneStale / queryOptionalStale / queryScalarStale; read-only checked
for await (const batch of db.queryStream(sql(`select id, email from users`))) { /* typed row[] batches */ } // also queryStreamStale
const billing = client.db('billing');                  // other database in the namespace
const inv = await billing.queryOne(sql('billing', `select id, total from invoices where id = $1`), [101]);
await db.transaction(async (tx) => { await tx.execute(sql(`…`), [/* … */]); });
```

Use function call syntax ``sql(`...`)`` (not tagged template ``sql`...` ``,
which TypeScript widens). Unquoted SQL aliases fold to lowercase
(`user_id as userId` becomes `userid`), so always double-quote mixed-case
aliases (`user_id as "userId"`). Column annotations (stripped before sending SQL):
- `col as :bigint` / `:string` / `:number` — keep name; change TS type **and**
  coerce `int` values at runtime (safe-int checked for `number`).
- `col as :MyType` or `col as ": MyType"` — keep name and schema nullability;
  narrow the TS type (e.g. a string union for a `text check (col in (...))`
  column or a `json` shape). Export `MyType` from the file configured in
  `[bun].types` in `ldp.toml` (or pass `--types <path>`) so `.ldp/queries.d.ts`
  imports it.
- `col as ": 'a' | 'b'"` — inline TS union without needing `[bun].types`.
- `col as "!"` / `col as "?"` — override nullability to non-null / nullable.
- Combined rename + nullability + type override: `col as "camelName: MyType"`,
  `col as "camelName!: MyType"`, `col as "newName?: bigint"` (double-quoted
  rename preserves case).

`:MyType` and inline unions are **compile-time TypeScript overrides only** (no
runtime check), so back closed value sets with a SQL `check (col in (...))`
constraint. Leading `-- @type: MyRow` (in inline `sql(...)` or `.sql` files)
registers a named row type accessible anywhere via `QueryRow<'MyRow'>` (multiple
queries may share a name if their row shapes match; mismatches fail
`ldp-bun types`). SQL in files: `import q from './q.sql' with { type: 'text' }`
(optional `-- @db: billing` first line).

When databases have `CREATE SYNC` projections or search collections on the
target server, `ldp-bun types` also augments `LdpSyncRegistry` and
`LdpCollectionRegistry` (accessible via `SyncDoc<'main', 'products_sync'>` and
`CollectionDoc<'storefront', 'products'>`), and reports schema compatibility
diagnostics between sync projections and live collections.

### Outbox & sync introspection / waits

Inspect delivery backlog or await outbox/sync catch-up after writes without polling:

```ts
const outbox = await db.outboxStatus(); // live pending/dropped counts and lane stats
const syncs = await db.syncsStatus();    // CREATE SYNC state, target health, and diagnostics

// Wait until outbox / named sync drains through the write's LSN (optional `follow: true`
// follows downstream subject/queue/sync triggers and search visibility up to 3 hops):
await db.waitOutbox({ lsn: ins.lsn, follow: true, timeoutMs: 5000 });
await db.waitSync('products_sync', { lsn: ins.lsn, follow: true });
```

### Migrations

A folder of paired `NNN_name.up.sql` + `NNN_name.down.sql` files (format and
rules in [sql.md]({{base}}/sql.md#migrations)). Apply from the CLI
(`bunx ldp-bun migrate up`, optionally `--scope <name>`; also `status` and
`down --steps N`; the seeds in `ldp.toml` / `LDP_SEEDS` need their `?pin=`)
or at startup under the
distributed lock `migrations/<database>`:

```ts
// Default scope ('default'):
const report = await client.db('main').migrate({ dir: './migrations', lockWaitMs: 30_000 });
const status = await client.db('main').migrateStatus({ dir: './migrations' });
await client.db('main').migrateDown({ dir: './migrations', steps: 1, allowDestructiveDown: false });

// Multiple independent scopes sharing the same database (e.g. 'service' and 'management'):
await client.db('main').migrate({ scope: 'service', dir: './migrations/service' });
await client.db('main').migrate({ scope: 'management', dir: './migrations/management' });
```

## Provisioning containers (explicit admin bootstrap only)

Keep durable container provisioning (KV stores, queues, databases, search catalogs)
strictly separate from normal application runtime code. Define a shared
`ProvisionOptions` manifest once, run it in an explicit bootstrap command or
deploy hook using `connectAdminFromEnv()` (reads `LDP_ADMIN_TOKEN`, never
falling back to `LDP_TOKEN`) and `admin.admin().provision(CONTAINERS)`, and
pass the same manifest to `client.setup({ containers: CONTAINERS, ... })` on
your `read_write` runtime client:

```ts
import { connectAdminFromEnv, type ProvisionOptions } from 'ldp';

// Shared container manifest (single source of truth):
export const CONTAINERS = {
  databases: { main: { tolerance: 2, readReplicas: 'all' } }, // pass { backup: false } to opt out of continuous backups
  catalogs: { storefront: { readReplicas: 'all' } },          // or string[] like ['storefront'] for defaults
  kvStores: {
    sessions: { tier: 'memory', ttlSecs: 900, maxBytes: 256 * 1024 * 1024, whenFull: 'evict' },
  },
  queues: {
    mail_jobs: {
      subjects: ['jobs.mail.>'],
      maxAgeSecs: 72 * 3600,
      ackWaitSecs: 60,
      maxDeliveries: 5,
      deadLetterSubject: 'dlq.mail',
    },
  },
} satisfies ProvisionOptions;

// Explicit bootstrap step (dev / staging / prod deploy — uses LDP_ADMIN_TOKEN):
// Returns { databases, catalogs, kvStores, queues } with applied: 'created' | 'updated' | 'unchanged'.
// Conflicting immutable settings (tier, latestPerSubject) throw ResourceError (.conflict).
await using adminClient = await connectAdminFromEnv({ name: 'shop-bootstrap' });
const provisioned = await adminClient.admin().provision(CONTAINERS);
// provision() is the only way to create or change containers (one container: a
// manifest with one entry); admin() also has deleteDatabase / deleteCatalog /
// deleteKvStore / deleteQueue. HttpClient has the same: http.admin().provision(CONTAINERS).

// Runtime app code (read_write LDP_TOKEN): pass `containers: CONTAINERS` into client.setup(...)
// to verify every container exists (fails fast if missing; never calls admin APIs).

// Any role (read_only+): inspect single containers or list all
const db = await client.getDatabase('main'); // DatabaseInfo | null (also getKvStore, getQueue, getCatalog)
const [kvs, queues, dbs, catalogs] = await Promise.all([
  client.listKvStores(), client.listQueues(), client.listDatabases(), client.listCatalogs(),
]);
await adminClient.admin().deleteKvStore('sessions');           // true if deleted, false if absent
await adminClient.admin().deleteQueue('mail_jobs');
await adminClient.admin().deleteDatabase('scratch');
await adminClient.admin().deleteCatalog('storefront');
```

The same methods (`admin().provision`, `admin().delete*`, `getKvStore`, `listKvStores`,
`getQueue`, `listQueues`, `getDatabase`, `listDatabases`, `catalog`,
`getCatalog`, `listCatalogs`) are also available on `HttpClient` (`connectHttp`).

## Search

Native binary protocol (`T_SEARCH_REQ` / `T_SEARCH_RESP` / `T_SEARCH_CHUNK`),
0-hop routed per catalog across serving search nodes:

```ts
// Catalog `storefront` is provisioned once by an admin; collections are read_write:
const products = client.catalog('storefront').collection('products');

// At startup (read_write token, or via client.setup({ collections: [...] })):
// applied is 'created' | 'updated' (reindexing in background) | 'unchanged'
const { applied, collection } = await products.ensure({
  fields: [
    { name: 'title', type: 'text', required: true },
    { name: 'brand', type: 'keyword', facet: true },
    { name: 'price', type: 'float', sort: true, facet: true },
    { name: 'createdAt', type: 'timestamptz', sort: true, facet: true },
  ],
});
const info = await products.info(); // CollectionInfo | null (same as client.catalog('storefront').getCollection('products'))
const diff = await products.diffSchema(); // read-only SchemaDiff without creating/mutating (or diffCollectionSchema(info, ProductSchema))
await products.waitReady({ timeoutMs: 30_000 }); // poll until schema reindexing completes (`!info.reindexing`)

// Typed schema definitions connect schema, InferDoc<T>, zero-arg ensure()/diffSchema(), and search results:
import { defineCollection, diffCollectionSchema, type InferDoc } from 'ldp';
const ProductSchema = defineCollection('products', {
  catalog: 'storefront', // optional default catalog for client.setup({ collections: [ProductSchema] })
  fields: [
    { name: 'title', type: 'text', required: true },
    { name: 'price', type: 'float', sort: true },
  ],
}).stored<{ slug: string }>(); // add unindexed stored fields
type Product = InferDoc<typeof ProductSchema>;
const typedProducts = client.catalog('storefront').collection(ProductSchema); // zero-arg .ensure() / .diffSchema()
// Pass `ProductSchema` directly in `client.setup({ collections: [ProductSchema] })` (or `{ catalog: 'storefront', collection: ProductSchema }`).

// Documents
await products.upsert({ id: '1', title: 'Red shoe', brand: 'acme', price: 59 });
const doc = await products.get<Product>('1');
await products.patch<Product>('1', { price: 49 });
await products.import([{ id: '2', title: 'Blue boot', brand: 'zeta', price: 89 }]);
await products.delete('2');
const removed = await products.deleteWhere({ where: 'price < $1', params: [10] });

// Structured SQL-like search with disjunctive facets and optional cross-catalog link
const res = await products.search<Product>({
  q: 'shoe',
  queryBy: ['title'],
  where: 'price < $1',
  params: [100],
  sort: ['price asc'], // also "random()", "random('seed')", or "random('seed', field)" (no sort: true needed)
  facets: [{ field: 'brand', selected: ['acme'], limit: 20 }],
  link: [{ catalog: 'crm', collection: 'sellers', from: 'sellerId', as: 'seller', fields: ['name'] }],
  limit: 20,
});
// res.found, res.searchTimeMs, res.hits ([{ document, score?, vectorDistance?, geoDistanceMeters? }]), res.facets

// Filters from user input: `bind` works in every `where` and in `sort`; never interpolate into a plain string.
const mine = await products.search({
  q: userText, // plain text, no operators
  queryBy: ['title'],
  where: bind.and(
    bind`tenantId = ${tenantId}`,
    brands.length > 0 && bind`brand = any(${brands})`,
    bind.or(bind`price < ${max}`, bind`onSale = ${true}`), // stays parenthesized; throws when empty
  ),
  sort: [bind`prices(priceListId = ${listId}).amount asc`],
});

// Multi-search across catalogs, collections or namespaces in one round trip
const batch = await client.multiSearch([
  { catalog: 'storefront', collection: 'products', q: 'shoe', queryBy: ['title'], limit: 5 },
  { namespace: 'other', catalog: 'shop', collection: 'brands', limit: 5 },
]);

// Read a whole collection of any size, as it is now: page by id in a snapshot until a page is empty
await client.catalog('storefront').snapshot(async (snap) => {
  for (let last = ''; ; ) {
    const { hits } = await snap.collection(ProductSchema)
      .search({ where: bind`id > ${last}`, sort: ['id'], limit: 5000 });
    if (hits.length === 0) break;
    last = hits.at(-1)!.document.id;
  }
});
```

`FieldSpec.type` is a typed union (`text`, `keyword`, `int`, `float`, `bool`,
`timestamptz`, `geopoint`, their `[]` arrays, `json[]`, and `vector(128|…)`),
so editors complete valid types and reject aliases or unknown ones before the
request is sent. Schema types, `where` grammar, correlated nested `json[]`,
intra-catalog joins, cross-catalog links, disjunctive facets, vector and geo
search: [search.md]({{base}}/search.md).

## Locks

```ts
await using lock = await client.lock('nightly_report', {
  mode: 'write',     // 'read' = shared with other readers
  maxWriters: 1,     // write only: how many writers may hold it at once (1 = alone)
  leaseMs: 15_000,     // renewed every lease/3 in the background
  waitMs: 5_000,       // 0 = only if free now
  owner: hostname(),
  onLost: () => abortWork(),
});
if (!lock) return;   // null: not granted within `waitMs`
lock.token;          // bigint fencing token, pass it to what you write
// released at scope end, or: await lock.release()
```

Shorthands: `client.lockWrite(name, waitMs)`, `client.lockRead(name, waitMs)`,
`client.lockWriters(name, maxWriters, waitMs)`, `client.listLocks(prefix?)`
(works with `read_only` tokens too).

`maxWriters` makes a write lock a counting lock: with `maxWriters: 3` three
holders run at once and the fourth waits, which caps parallel work (for
example one lock per queue worker, so only N consume at a time). It is typed:
`{ mode: 'read', maxWriters: 2 }` does not compile. Every writer of a lock
names the same number while any writer holds or waits for it; another number
throws `LockError` (`err.conflict`, `max_writers_mismatch`). Readers exclude
writers and the other way round.

When one process holds many locks (for example virtual actor shards), open a
**lock session** so one background heartbeat renews all of them and closing
or expiring the session releases them together in bounded batches:

```ts
await using session = await client.lockSession({
  leaseMs: 15_000,
  owner: hostname(),
  onLost: () => deactivateAllShards(),
});
const shard0 = await session.lock('actors/shard/0', { mode: 'write', waitMs: 0 });
const shards = await client.listLocks('actors/shard/');
// shard0?.token, shard0?.lost; session.close() or scope end releases all locks in the session
```

## Actors (opt-in: `ldp/actors`)

Virtual actors built into the client: one single-threaded, addressable,
stateful instance per id, hosted on whichever process holds its shard and
moved on failover. Bun and Rust hosts and callers interoperate (one wire
contract), so a Bun app can call actors a Rust worker hosts and the other way
around. For durable kinds an administrator creates the mailbox queue once
(or adds `actor_mailboxes: mailboxQueueSpec()` to the `queues` of your
`provision` manifest); a host with durable kinds refuses to start when the
queue is missing or does not collect `actors.v1.q.>`:

```bash
ldp admin queue create actor_mailboxes -n shop --subjects 'actors.v1.q.>'
```

The host does placement, one turn at a time per id, idle deactivation and
reminders; state is yours. Define each kind with an activation function that
loads the actor with what your app already has, and write state back in
`handle` (or `flush`) with `ctx.fencingToken`, so a host that lost the shard
is refused:

```ts
import { defineActor, actorRef, startActorHost, Reply, ActorFencedError, type Actor, type ActorCtx } from 'ldp/actors';
import { sql, type DatabaseHandle } from 'ldp';

type Add = { by: number };
type Total = { total: number };

// create table counters (id text primary key, total bigint not null, fencing_token bigint not null)
class Counter implements Actor<Add, Total> {
  private constructor(private db: DatabaseHandle, private total: number) {}
  static async load(db: DatabaseHandle, ctx: ActorCtx) {   // first request (or after idle)
    const row = await db.queryOptional(sql(`select total from counters where id = $1`), [ctx.id]);
    return new Counter(db, row?.total ?? 0);
  }
  async handle(ctx: ActorCtx, req: Add) {                   // one turn at a time per id
    this.total += req.by;
    const written = await this.db.execute(
      sql(`insert into counters (id, total, fencing_token) values ($1, $2, $3)
           on conflict (id) do update set total = excluded.total, fencing_token = excluded.fencing_token
           where counters.fencing_token <= excluded.fencing_token`),
      [ctx.id, this.total, ctx.fencingToken],
    );
    if (written === 0) throw new ActorFencedError();          // a newer owner wrote: give the shard up
    return Reply.send({ total: this.total });
  }
}

const db = client.db('main');
export const counters = defineActor('counters', (ctx) => Counter.load(db, ctx)); // types inferred
// defineActor('carts', (ctx) => Cart.load(db, ctx), { durable: true })         // also callDurable (stored mailbox)
// defineActor('tickets', (ctx) => Tickets.load(db, ctx), { writeBehind: { flushIntervalMs: 250, batchSize: 200 } })
//   -> return Reply.sendAfterFlush(reply) and implement flush(ctx); replies go out after flush succeeds
// any kind: { idleTimeoutMs } deactivates an idle actor (default 5 min)

const host = startActorHost(client, { actors: [counters] }); // SIGINT/SIGTERM stop it (or pass signal); start errors reject host.done
// A definition (or actorRef) is not connected: connect it to a client to call it.
const live = counters.connect(client);
const { total } = await live.call('c1', { by: 2 });                     // retries while a shard moves
await live.callDurable('c1', `add:${reqId}`, { by: 1 }, { timeoutMs: 30_000 }); // durable kinds; stored once per command id
const remote = actorRef<Add, Total>('counters').connect(client);        // callers without the implementation
await host.stop();                                                       // finishes turns, flushes, releases shards
```

`ctx` has `client`, `kind`, `id`, `shard`, `fencingToken`, `lost`,
`spawnBackground((signal) => ...)` (aborted and awaited before `onDeactivate`
and `flush`), `signal`, `touch()` (resets idle timer), `deactivate()`,
`draining` / `drainSignal`, and
`scheduleReminder(name, delayMs, payload)` / `cancelReminder(name)`
(scheduling a name again replaces it; use one to expire idle state: the actor
deletes its own row when it fires). Actors can implement `onDeactivate(ctx, reason)`
for cleanup even when fenced or failed, pass `{ idleTimeoutMs: 0 }` to disable
auto-idle, and use `kv.putFenced(..., ctx.fencingToken)` (throwing `FencedError`,
which automatically fences the shard). `host.beginDrain()` sheds empty shards
immediately and active shards as actors deactivate (`host.waitDrained(timeoutMs)`,
`host.activeActors`); hosts cooperatively rebalance shards across healthy hosts
by default (empty shards first). A handler error is answered to the caller
as `ActorCallError` (`actorKind`, `id`, `message`) and deactivates the actor; a call with no host in time
rejects with an `unavailable` `LdpError`. A `callDurable` timeout does not
mean the command is lost: it stays stored and runs once; read its effect
instead of calling again with a new command id. The contract (subjects, locks,
envelopes) is in `ldp/docs/actors-workflows.md`.

## Workflows (opt-in: `ldp/workflows`)

Durable workflows built into the client: an async function whose steps are
remembered in SQL, so a run survives crashes and redeploys, sleeps for up to
100 years and waits for signals. Bun and Rust workers and callers
interoperate (one contract). An administrator creates the database and the
wake queue once; setup applies the `_workflows` schema (migration scope
`_workflows`; or copy `workflowMigrations()` into your own migrations):

```bash
ldp admin queue create wf_wake -n shop --subjects 'wf.v1.wake.>' --latest-per-subject
```

(or add `wf_wake: wakeQueueSpec()` to the `queues` of your `provision`
manifest). A worker refuses to start when the queue does not collect
`wf.v1.wake.>` with `latestPerSubject`.

```ts
import { defineWorkflow, workflowRef, workflowsSetup, startWorkflowWorker, WorkflowFailedError } from 'ldp/workflows';

await client.setup({ queues: ['wf_wake'], migrations: [workflowsSetup({ database: 'main' })] });

export const orders = defineWorkflow<{ orderId: string }, { chargeId: string }>('order', async (ctx, input) => {
  const chargeId = await ctx.step('charge', () => charge(input.orderId, ctx.idempotencyKey('charge'))); // once per run
  await ctx.stepTx('reserve', (tx) => tx.sql('update stock set n = n - 1 where id = $1', [input.orderId])); // exactly once, same tx
  const approval = await ctx.waitSignal<{ by: string }>('approved');              // suspends until signalled
  await ctx.sleep('cancel_window', 10 * 60_000);                                   // SQL timer, database time
  const claim = await ctx.waitSignalOrTimeout<{ cents: number }>('claim', 90 * 86_400_000); // null on timeout
  if (!approval.by) throw new WorkflowFailedError('no approver');                 // fails the run for good
  return { chargeId };                                                             // other errors retry with backoff
});

const worker = startWorkflowWorker(client, { workflows: [orders], database: 'main' }); // SIGINT/SIGTERM stop it

// A definition (or workflowRef) is not connected: connect it to start, signal, get, cancel.
const wf = orders.connect(client, { database: 'main' });
await client.db('main').transaction(async (tx) => {
  await tx.sql('insert into orders (id) values ($1)', ['o1']);
  await wf.start('o1', { orderId: 'o1' }, { tx });          // false if run 'o1' exists; wakes after commit
});
await wf.signal('o1', 'approved', { by: 'ada' });            // false if already signalled; { tx } works too
const run = await wf.get('o1');                              // { status, input, output, error } or null
await wf.cancel('o1', { reason: 'customer' });            // { tx } works for get and cancel too
const remote = workflowRef<{ orderId: string }, { chargeId: string }>('order').connect(client); // no implementation
await worker.stop();
```

Workflow code reruns from the top on every wake: keep everything with side
effects, and anything that must stay the same across reruns (`Date.now()`,
random ids), in steps. Step keys are unique per run (a reused key fails the
attempt; in a loop include the index). Never swallow `WorkflowSuspended` or
`WorkflowFencedError`: in a `catch`, `if (isWorkflowControl(err)) throw err;`
first. Pass `ctx.idempotencyKey(key)` to external APIs.
`ctx` has no database or client handle on purpose: domain SQL goes in
`stepTx`. Runs are fenced with the run lock's token (`ctx.fencingToken`): a
worker that lost the lock stops at its next step and can no longer write the
run. In tests, `waitForWorkflowEnd(wf, runId)` from `ldp/testing` polls until
a run ends. A worker refuses to start
(`migration` error on `worker.done`) until the schema is applied. The contract
is in `ldp/docs/actors-workflows.md`.

## Delayed messages and schedules

```ts
// Published by the cluster later (at most 30 days), like publishStored, with header `ldp-tick` (UTC RFC 3339)
const { at, replaced } = await client.publishDelayed('reminders.send', { user: 7 }, {
  delayMs: 15 * 60_000,      // or at: new Date(...) / RFC 3339 string / epoch ms
  msgId: 'reminder_7',     // replaces one waiting with this id; also the message id when sent
});
await client.cancelDelayed('reminder_7');   // true if it was waiting

// Read-write token. Fires once per tick across the cluster (headers ldp-tick, ldp-schedule)
const { applied, schedule } = await client.schedule('cleanup').ensure({
  subject: 'jobs.cleanup',
  everyMs: 300_000,       // 5 minutes; or cron: '0 6 * * mon-fri', timezone: 'Europe/Stockholm'
  missed: 'skip',          // default; 'latest' fires once, 'all' each missed tick (max 100)
  payload: '{"job":"cleanup"}',
  headers: { 'content-type': 'application/json' },
});
await client.schedule('cleanup').info();        // ScheduleInfo | null
await client.listSchedules();               // nextAt, fired, missedTicks, lastFiredAt, createdAt, lastError
await client.schedule('cleanup').pause(); await client.schedule('cleanup').resume();
await client.schedule('cleanup').run();        // publish now
await client.schedule('cleanup').delete();
```

The HTTP client has `publishDelayed`, `cancelDelayed`, `listSchedules` and
the same `schedule(name)`.

## HTTP client (browser or no TCP)

`connectHttp` talks to the data port (7422). It covers subject publish/request
(`publish`, `request`), SQL via `http.db()` / `http.db(name)` (`sql`, `sqlStale`,
`sqlStream`, `query*`, `queryStream*`, `transaction`), `describe`, `listDatabases`,
namespace resources (`admin().provision`, `admin().delete*`, `get*`, `list*`), search (`catalog(c).collection(...)`, `multiSearch`), and
locks (`listLocks`, `lock`, `lockWrite`, `lockRead`) — **not** key-value data
ops, subscriptions or queue consumers.

```ts
import { connectHttp } from 'ldp';
using http = connectHttp({ endpoints: ['https://ldp.example.internal:7422'], namespace: 'shop', token, database: 'main' });
await http.publish('events.viewed', { productId: 42 }, { msgId: 'view_1' }); // stored in collecting queues
const rows = await http.db().sqlStale('select id, title from products limit 20');
const hits = await http.catalog('storefront').collection('products').search<Product>({ q: 'shoe', queryBy: ['title'], where: 'price < $1', params: [100] });
```

A name or id of `.` or `..` is refused over HTTP (`fetch` would resolve it into
another path); the binary client takes them as document ids.

A browser needs the server started with `--cors-origins`, and a token in a
browser is visible to its users: give it a `read_only` token scoped to a
namespace that holds only public data.

## Errors

All extend `LdpError`: `RefusedError`, `RateLimitedError`,
`IncompatibleVersionError`, `UnreachableError`, `ClosedError` (client closed or
access revoked), `TimeoutError`, `NoRespondersError`, `UnknownError` (write
outcome unknown), `KvError`, `QueueError`, `LockError`, `SqlError`,
`SearchError`, `ResourceError`, `MigrationError`, `EnvironmentError`.

Every error has the same shape as the Rust `ldp_client::Error` variants:
`err.kind` is one of `'invalid' | 'conflict' | 'notFound' | 'permission' |
'unavailable' | 'unknown' | 'full' | 'tooLarge' | 'timeout' | 'noResponders' |
'closed' | 'unreachable' | 'rateLimited' | 'incompatibleVersion' |
'environment' | 'migration' | 'internal'`, with getters `err.conflict`,
`err.notFound`, `err.unknown`, …. Branch on those, not on numeric codes or
HTTP status. Typed errors keep their detail: `KvError.code`, `SqlError.sqlstate`
/ `.status` / `.retry`, `MigrationError.reason`.

## OpenTelemetry tracing

Pass any `@opentelemetry/api` tracer (`trace.getTracer('my-app')`) to `connect()`, `connectFromEnv()`, or `connectHttp()` — no wrapper package or extra dependency is required. When omitted, tracing incurs zero overhead.

```ts
import { trace } from '@opentelemetry/api';
import { connectFromEnv, connectHttp } from 'ldp';

const tracer = trace.getTracer('orders-service');

await using client = await connectFromEnv({
  name: 'orders-service',
  tracer,                 // emits CLIENT spans on SQL, KV, queue, search, lock, timer, admin, pub
  recordSqlText: false,   // set true to attach raw SQL as `db.query.text` (default false)
});

using http = connectHttp({
  endpoints: process.env.LDP_HTTP!,
  namespace: 'shop',
  token: process.env.LDP_TOKEN!,
  tracer,                 // emits CLIENT spans and sends W3C `traceparent` / `tracestate` headers
});
```

On the binary protocol, `Client` sends a `T_TRACE` prefix frame for sampled spans (`-01`, when the server negotiates `FEAT_TRACE`) carrying W3C `traceparent` and `tracestate` — linking client `ldp.sql` / `ldp.kv.*` / `ldp.queue.*` / `ldp.search` spans directly to server-side `rpc` and `ldp::sql` spans when `--otlp-endpoint` is set — while omitting `T_TRACE` on unsampled (`-00`) spans so server requests stay on zero-copy/batched fast paths (`HttpClient` always propagates standard W3C headers).

## Testing with `ldp/testing`

`startSim` / `useSim` run `ldp simulate` automatically from either a local `ldp` binary (`LDP_BIN`, `{ bin }`, or `ldp` on `PATH`) **or** an ephemeral Docker container (`docker run --rm -d -p 127.0.0.1:0:7422 -p 127.0.0.1:0:7423 ghcr.io/lowercase-ab/ldp:{{version}}`) when no binary is installed (so it works out of the box on macOS, Windows, and Linux CI alike). Set `LDP_SIM_URL` to reuse a long-lived simulator across runs (`useSim` attaches without stopping it on `close()`). Guard simulator tests with `isSimAvailable()`: `sim.uiUrl` is the web UI on the simulator's HTTP port (no sign-in): print it to look at and change the data by hand (SQL editor, KV stores, queues, search).

```ts
import { isSimAvailable, useSim, startSim, connectSim, connectSimFromEnv, type SimHarness } from 'ldp/testing';

describe.skipIf(!isSimAvailable())('with the simulator', () => { /* … */ });
```

Import only from `'ldp/testing'` in test files (subpath export — zero production parse/startup overhead). Application code uses the real `Client` / `HttpClient` / `connectFromEnv()` unchanged:

```ts
import { isSimAvailable, useSim, startSim, connectSim, connectSimFromEnv, type SimHarness } from 'ldp/testing';

// Start (local binary or ephemeral Docker) or attach to LDP_SIM_URL; provision + migrate in one call.
// If your app boots itself and runs client.setup(), pass only `provision: CONTAINERS` here.
await using sim: SimHarness = await useSim({
  namespace: 'shop',
  database: 'main',
  frozen: true,
  provision: CONTAINERS,
  setup: { containers: CONTAINERS, migrations: [{ database: 'main', dir: './migrations' }] },
});

using _env = sim.applyEnv();                   // sets LDP_SEEDS (?pin= included), LDP_NAMESPACE, LDP_TOKEN, LDP_DATABASE; restores on exit
await using client = await sim.connect();      // real ldp Client (or call app's connectFromEnv() unchanged)
using http = sim.connectHttp();                // real ldp HttpClient

await sim.clock.advance(60_000);               // expire KV TTLs, locks, ack_wait; fire timers/schedules; advance SQL NOW()
await sim.kvStore('cache').evictPrefix('user:');    // bust cache keys (or evictAll() / evict([...]))
await sim.kvStore('cache').setFull(true);           // exercise KV_FULL handling
await sim.kvStore('cache').setStaleLag(true);       // freeze stale-read snapshot
await sim.db('main').setStaleLag(true);        // freeze SQL stale-read snapshot + minLsn checks
await sim.outbox().pause();                    // hold SQL outbox delivery until sim.outbox().flush()
await sim.faults.failNext({ component: 'sql', target: 'main', kind: 'conflict' });
// Note: `unavailable` with `remaining: 1` is retried transparently by the client; use `remaining: null` (or `unknown`) to test unretried error mapping.
await sim.reset();                             // <1ms clean slate; re-applies remembered provision/setup (pass `{ rebootstrap: false }` to skip)

// Share one running simulator across parallel test files without clashes:
const isolated = await sim.isolatedNamespace('orders', { provision: CONTAINERS });
```
