# LDP from Node.js and other JavaScript runtimes (Tier 2)

Part of the LDP skill ([SKILL.md]({{base}}/SKILL.md) explains the concepts;
read it first). This client speaks the binary protocol over `node:tls` (TLS 1.3
with `X25519MLKEM768`, requiring OpenSSL 3.5 or newer — Node 22.17+ / Node 24+)
for Node and other non-Bun runtimes. **On Bun, use [bun.md]({{base}}/bun.md)
instead**: same package, more features.

It covers subjects, queues, KV stores (including `publishTo` and `parseKvEvent`), raw SQL, search and locks. It does
**not** have: typed `query*()` helpers, a
`transaction()` helper, migrations, or async-iterator subscriptions.

## Install

```bash
npm install github:lowercase-ab/ldp-ts#v{{version}}     # or pnpm / yarn; Node picks this client
```

```ts
import { connect } from 'ldp';      // Node resolves the "default" export: this client
import { connect } from 'ldp/ts';   // explicitly
```

The package ships TypeScript sources; run it with a TS-aware runtime/loader
or bundle it.

## Connect

```ts
const client = await connect({
  seeds: process.env.LDP_SEEDS!.split(','),  // the connection string: host:7423,…?pin=…
  namespace: 'shop',
  token: process.env.LDP_TOKEN!,      // or user + password
  name: 'orders-service',
  onStatus: (s, detail) => console.log('ldp', s, detail),   // 'connected' | 'reconnecting' | 'closed'
  onError: (msg) => console.warn('ldp refused', msg),
});
await client.close();
```

One client per namespace; it reconnects and re-subscribes by itself.

## Subjects

```ts
client.publish('orders.eu.created', JSON.stringify({ orderId: 1 }), { headers: { 'content-type': 'application/json' } });
await client.flush();

const sub = client.subscribe('orders.*.created', (msg) => {   // a handler is required
  console.log(msg.subject, msg.text(), msg.header('content-type'));
});
sub.unsubscribe();

client.subscribe('prices.get', (msg) => msg.respond(`price of ${msg.text()}`));
const answer = await client.request('prices.get', 'apples', { timeoutMs: 2000 }); // NoRespondersError if none listening
const durable = await client.requestStored('actors.s.1.ping', 'hi', { msgId: 'req_1', timeoutMs: 5000 });
```

Put ids into subjects with ``subject`users.${userId}.>` `` (imported from the
client): it throws unless the value is exactly one token.

## Queues

```ts
const { queues } = await client.publishStored('jobs.mail', '{"orderId":77}', {
  msgId: 'order_77',                                 // idempotent retries
  headers: { 'content-type': 'application/json' },
  sync: false,
});

const workers = client.queue('jobs').consumer('mail_workers').filter('jobs.mail.>').batch(64); // .fromNew()
for (;;) {
  const d = await workers.poll(5000);              // null on timeout
  if (!d) continue;
  if (d.kind === 'missed') { console.warn(`dropped ${d.from}..=${d.to}`); continue; }
  await workers.extend([d.message.seq], { leaseMs: 60_000 }); // keep lease alive for long work
  try {
    await handle(JSON.parse(d.message.text()));
    await workers.ack([d.message.seq]);            // { sync: true } to fdatasync the floor
  } catch {
    await workers.nack([d.message.seq], { delayMs: 5_000 }); // retry after 5s
  }
}

// Inspect, purge, requeue DLQ, read live metrics & control consumers (`QueueHandle`):
const dlq = client.queue('dlq_mail');
const { messages } = await dlq.peek({ limit: 50 });     // also dlq.get(seq), dlq.delete([...]), dlq.purge(...) (HTTP accepts `all: true` if unfiltered)
for (const m of messages) parseDeadLetterHeaders(m.headers);
await dlq.requeue({ seqs: messages.map((m) => m.seq), delete: true }); // or dlq.requeueAll(...)
await client.queue('jobs').setControls('mail_workers', { rateLimit: { max: 50, perMs: 1000 }, maxInFlight: 32 });
await client.queue('jobs').consumer('old_workers').delete();
```

## KV stores

```ts
const users = client.kvStore('users');
const v = await users.put('users/42', '{"name":"Ada"}', { headers: { 'content-type': 'application/json' }, ttlSecs: 3600 });
await users.put('users/42', '{"name":"Ada L"}', { expect: v });       // CAS; 0n = create-only
const e = await users.get('users/42');           // { version, time: Date, headers, value, text(), json() } | null
await users.getStale('users/42');
const page = await users.scan({ start: 'users/', end: 'users0', limit: 100 });  // { items: [{ key, keyText(), entry }], more }
await users.scanStale({ start: 'users/' });
await users.delete('users/42', { expect: v, sync: true });
const { value: hits } = await users.incr('hits/home', 1, { ttlSecs: 120 }); // atomic UTF-8 i64 counter (also decr)
await users.batch([
  { key: 'users/43', value: 'carol', expect: 0n },
  { key: 'users/41', value: null },   // delete
], { sync: true });
```

Every error extends `LdpError` and carries `kind` (`'invalid' | 'conflict' | 'notFound' | 'permission' | 'unavailable' | 'unknown' | 'full' | 'timeout' | …`) with matching getters (`err.conflict`, `err.notFound`, …). `KvError` / `QueueError` / `LockError` also keep their numeric `code`; `SqlError` keeps `sqlstate` and `status`.

## SQL

```ts
const { results } = await client.db('main').sql('select name, price from items where id = $1', [7]);
for (const [name, price] of results[0].rows) console.log(name, price);   // also .columns, .tag, .rowsAffected

const ins = await client.db('main').sql('insert into items (name) values ($1)', ['shoe']);
await client.db('main').sql('select count(*) from items', [], { stale: true, minLsn: ins.lsn });

// SQL put together at run time: each ${value} is sent as a parameter (also bind.and / bind.or / bind.ident).
import { bind } from 'ldp';
await client.db('main').sql(bind`select id from items where name = ${name}`);

// Transactions across requests (serializable). On SqlError with .retry (40001), run it all again.
const { session } = await client.db('main').sql('begin');
try {
  await client.db('main').sql('update items set price = $1 where id = $2', ['4.50', 7], { session });
  await client.db('main').sql('commit', [], { session });
} catch (e) {
  await client.db('main').sql('rollback', [], { session }).catch(() => {});
  throw e;
}

// Cross-database read-only SQL across sibling databases in this namespace (@db.table):
await client.db('orders').sql('select o.id, u.name from orders o join @users.profiles u on u.id = o.user_id', [], { stale: true });

// Large results: sql() transparently reassembles chunked responses (> 4 MiB).
// Use sqlStream() / sqlStreamStale() for incremental ~512 KiB row batches (break / .cancel() sends SQL_CANCEL):
for await (const batch of client.db('main').sqlStream('select id, body from big')) {
  for (const row of batch.rows) { /* ... */ }
}

const outbox = await client.db('main').outboxStatus();
const syncs = await client.db('main').syncsStatus();
await client.db('main').waitOutbox({ lsn: outbox.lsn, follow: true, timeoutMs: 5000 });
await client.db('main').waitSync('products_sync', { lsn: outbox.lsn, follow: true });
```

Parameters and values map as in [bun.md]({{base}}/bun.md#sql). `SqlError`
has `code` (SQLSTATE), `status` and `retry`. A request in flight when the
connection drops rejects with `ClosedError`: it may or may not have run.

## Search and locks

```ts
// Catalog `storefront` is provisioned once by an admin; collections are read_write:
const storefront = client.catalog('storefront');
const products = storefront.collection('products');

// read_write token; applied is 'created' | 'updated' | 'unchanged'
const spec = {
  fields: [
    { name: 'title', type: 'text', required: true },
    { name: 'brand', type: 'keyword', facet: true },
    { name: 'price', type: 'float', sort: true },
  ],
} as const;
const diff = await products.diffSchema(spec); // read_only non-mutating check
const { applied } = await products.ensure(spec);
await products.waitReady({ timeoutMs: 30_000 });
await products.upsert({ id: '1', title: 'Red shoe', brand: 'acme', price: 59 });
await products.patch('1', { price: 49 });
const doc = await products.get('1');
await products.import([{ id: '2', title: 'Blue boot', brand: 'zeta', price: 89 }]);
const res = await products.search({
  q: 'shoe', queryBy: ['title'], where: 'price < $1', params: [100],
  sort: ['price asc'], // also "random()", "random('seed')", or "random('seed', field)"
  facets: ['brand'], limit: 20,
});
// Filters from user input: `bind` in `where` and `sort`, never interpolation into a plain string (see bun.md).
await products.search({ where: bind.and(bind`tenantId = ${tenantId}`, max !== undefined && bind`price < ${max}`) });
await products.delete('2');
await products.deleteWhere({ where: 'price = 0' });
const batch = await client.multiSearch([{ catalog: 'storefront', collection: 'products', q: 'shoe', queryBy: ['title'] }]);
// Read a whole collection of any size, as it is now: page by id in a snapshot until a page is empty (see search.md).
await storefront.snapshot(async (snap) => {
  const first = await snap.collection('products').search({ where: 'id > $1', params: [''], sort: ['id'], limit: 5000 });
});
const cols = await storefront.listCollections();
const info = await storefront.getCollection('products');
await storefront.deleteCollection('products');

const lock = await client.lock('nightly_report', { mode: 'write', /* maxWriters: 3 (write only) */ leaseMs: 15_000, waitMs: 5_000, owner: 'worker-1' });
if (lock) {
  try { /* lock.token: fencing token */ } finally { await lock.release(); }
}
const session = await client.lockSession({ leaseMs: 15_000, owner: 'node-a' });
try {
  const shard = await session.lock('actors/shard/0', { mode: 'write', waitMs: 0 });
} finally {
  await session.close();
}
const activeLocks = await client.listLocks('actors/shard/'); // works with read_only tokens too

// Delayed messages and schedules (see bun.md: same API)
const { at, replaced } = await client.publishDelayed('reminders.send', '{"user":7}', { delayMs: 900_000, msgId: 'reminder_7' }); // at: Date
await client.cancelDelayed('reminder_7');
await client.schedule('cleanup').ensure({ subject: 'jobs.cleanup', everyMs: 300_000 });

// Namespace resources: admin().provision / admin().delete* need an admin token,
// list* works with any role. provision is idempotent (created | updated | unchanged).
await adminClient.admin().provision({
  databases: { main: {} }, // 3 copies by default; { tolerance: 2 } for 5, { backup: false } to opt out of continuous backups
  catalogs: ['storefront'],
  kvStores: { sessions: { tier: 'memory', ttlSecs: 900, whenFull: 'evict' } },
  queues: { mail_jobs: { subjects: ['jobs.mail.>'], ackWaitSecs: 60, maxDeliveries: 5, deadLetterSubject: 'dlq.mail' } },
});
const [kvs, queues, dbs, catalogs] = await Promise.all([
  client.listKvStores(), client.listQueues(), client.listDatabases(), client.listCatalogs(),
]); // DatabaseInfo includes `backup: boolean`
await adminClient.admin().deleteKvStore('sessions'); // true if deleted, false if absent
```

`FieldSpec.type` is a typed union (`text`, `keyword`, `int`, `float`, `bool`,
`timestamptz`, `geopoint`, their `[]` arrays, `json[]`, and `vector(128|…)`),
so editors complete valid types and reject aliases or unknown ones before the
request is sent. Search syntax, schema types and facets:
[search.md]({{base}}/search.md).
