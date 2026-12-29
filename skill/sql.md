# LDP SQL databases

Part of the LDP skill ([SKILL.md]({{base}}/SKILL.md)). Read this next to your
client file when writing schemas, queries or migrations. The dialect follows
PostgreSQL wherever ISO SQL leaves room; the differences below are the ones
that bite.

A database lives in a namespace, is created by an admin (web UI or
`ldp admin db create`), and is replicated (3 voting copies by default,
majority commit, automatic failover). Tables are created with SQL, usually
from migrations.

## Types: exactly these, no aliases

`bool`, `int` (64-bit), `float` (64-bit), `decimal[(p[, s])]` (≤ 28 digits),
`text`, `bytes`, `uuid`, `date`, `time`, `timestamp`, `timestamptz`,
`interval`, `json`, and one-dimensional arrays `T[]` (indexed from 1).

Not accepted: `integer`, `bigint`, `smallint`, `serial`, `varchar(n)`,
`char(n)`, `boolean`, `bytea`, `double precision`, `numeric`, `jsonb`,
`create type … as enum`. Use instead: `int generated always as identity`
for ids (or `uuid default uuid_generate_v7()` / `uuid_generate_v4()`), `text` plus
`check (char_length(col) <= n)`, `text check (col in ('a','b'))` for enums.
Typed queries can narrow `CHECK`-constrained columns directly in SQL
(`col as :MyType` or `col as ": 'a' | 'b'"` in Bun, `col as :MyEnum` in Rust)
rather than mapping or re-validating in application code.

## Behaviour to know

- **Every transaction is serializable.** Conflicts fail with `40001`
  (HTTP 409): rerun the whole transaction. A single request (one statement,
  or several without parameters) is retried by the server itself.
- **Parameters**: `$1, $2, …` only, never string concatenation; the clients'
  `bind` / `SqlFragment` builds dynamic SQL safely. A request with parameters
  must hold exactly one statement (`42601`).
- **Session time zone is always UTC**; `timestamptz` stores a UTC instant and
  output is ISO 8601 / RFC 3339 (`2026-01-15T10:30:00Z`), intervals as ISO 8601
  durations (`P1DT1H`). For DST-accurate local-zone math in SQL (such as
  `group by (created_at at time zone $1)::date`), `at time zone`,
  `date_trunc(field, timestamptz, tz)`, and `make_timestamptz(..., tz)` accept
  IANA zone names (`'Europe/Stockholm'`) and ISO-8601 offsets (`'+02:00'`);
  non-UTC expressions are non-immutable (`42P17` in indexes and generated
  columns). Format for display in the client.
- **Text compares by code point** (byte order); no `COLLATE`.
- **Binary encoding:** `encode(bytes, 'hex' | 'base64' | 'base64url')` and
  `decode(s, 'hex' | 'base64' | 'base64url')` follow RFC 4648 (single-line
  output, `'base64'` padded, `'base64url'` unpadded; `decode` ignores ASCII
  whitespace and accepts optional `=` padding; no `'escape'`).
- `int / int` truncates (`7/2 = 3`); `sum(int)` is `int` (errors on overflow).
- A table without a primary key gets a hidden `rowid`. Foreign keys get an
  index automatically. Constraints are never deferrable.
- DDL is transactional. `create index concurrently` and standalone `alter table`
  rewrites/constraint validations run online in bounded chunks without blocking
  concurrent reads or writes (pass `-- @transactional: false` in a migration to
  run them outside an explicit transaction). One commit holds at most 100 MiB
  (`54000`), which `create index` or `alter table` on a large table inside a
  transaction can exceed.
- Supported: CTEs and `with recursive`, window functions, grouping sets,
  `lateral`, `on conflict … do update` (no `merge`), `returning`,
  `update … from`, `delete … using`, `select … for update [nowait | skip locked]`,
  partial / expression / covering (`include`) / inverted indexes, generated
  `stored` columns, read-only views, PG `json` operators (`-> ->> #> @> ?` …)
  and regex operators (Rust regex syntax: no backreferences or lookaround).
- Not supported by design: cursors, `listen`/`notify`, `grant`/`revoke`
  (access is namespace roles), stored functions/procedures, writable or
  materialized views, `set` session settings, `pg_catalog`.
- The planner is rule-based, with no statistics. Use `explain analyze`, and
  the database's insights page (or `ldp admin db insights`) for table and index
  sizes, slow queries, and suggested indexes.
- SQLSTATEs follow PostgreSQL: `23505` unique, `23503` foreign key, `23502`
  not null, `23514` check, `40001` retry, `57P03` primary changing (retry),
  `40003` commit outcome unknown, `25006` write with a read-only token,
  `54000` a limit exceeded, `53200` transaction too large (split it),
  `54001` a statement nested over 1,000 levels (each `and`/`or`/operator in a
  chain counts: use `in (…)` or `= any($1)`).
- A primary or index key is at most 2,048 bytes encoded, all parts and the
  primary key together (`54000`). Index long text by its hash: `create index on
  t (md5(body))`.

## Writing fast queries

ldp's planner is rule-based and keeps no statistics, so how you write a query
determines the plan. On the same schema and indexes, these patterns avoid full
scans and per-row loops:

- **Explicit booleans and pushed `not`.** Write `where is_active = true` (or
  `= false`), not bare `where is_active` / `where not is_active`, so the index
  matches. Push `not` into comparisons (`x >= 10` instead of `not (x < 10)`).
- **Literal prefix searches.** `like 'abc%'` does not use a B-tree index; for a
  literal prefix (no `_` or `%` inside the prefix), write UTF-8 range bounds:
  `where category >= 'abc' and category < 'abd'`.
- **Keep `exists` decorrelatable.** Do not put `limit 1` or `order by` inside
  `exists (…)` — it breaks semi-join conversion and forces per-row execution.
  Prefer `not exists` over a correlated `not in`.
- **Avoid outer `coalesce` around correlated scalar aggregates.**
  `coalesce((select sum(x) from o where o.user_id = u.id), 0)` blocks
  decorrelation; put `coalesce` inside the subquery or write an explicit
  `left join (select user_id, sum(x) as total from o group by user_id) s on s.user_id = u.id`.
- **Use `left join`, not `right join`.** `right join` skips predicate pushdown,
  reordering, lookup joins, and build-side swaps; swap the tables to `left join`.
- **Lists and composite prefixes.** On a composite index `(a, b)`, expand
  `a in ('x', 'y') and b >= $1` to `(a = 'x' and b >= $1) or (a = 'y' and b >= $1)`.
  Above 1,000 items use `= any($1)` (plain `in (…)` stops using the index at
  1,001 items); for composite `(a, b) in ((1, 2), …)`, write
  `join (values (1, 2), …) as v(a, b) on t.a = v.a and t.b = v.b`.
- **Push filters and limits into local subqueries.** Automatic pushdown into
  `union all` branches is remote-only; write `where` and `order by … limit n`
  inside each local `union all` branch, CTE, and derived table, and keep
  non-aggregate filters in `where` rather than `having`.
- **Set operations and secondary-index extremes.** Rewrite distinct `except` /
  `intersect` as `not exists` / `exists` to get vectorized anti/semi joins. For
  ungrouped `min`/`max` on a `not null` secondary-index column, write
  `order by col asc/desc limit 1`.
- **Job queues, fact aggregations, and partial indexes.** Index the `order by`
  columns of `for update skip locked` queries (for example
  `(status, priority, run_at)`) so claims do not sort the whole table.
  Pre-aggregate large fact tables before joining dimensions, and repeat a
  partial index's exact `where` predicate on stricter filters or nullable FK
  joins.

## Style

Lowercase SQL, `snake_case` plural tables, `snake_case` columns, `camelCase`
keys inside `json`. Unquoted SQL identifiers and aliases fold to lowercase
(PostgreSQL rules), so double-quote `camelCase` output aliases
(`user_id as "userId"`).

```sql
create table orders (
  id int generated always as identity primary key,
  customer_id int not null references customers (id),
  status text not null default 'new' check (status in ('new', 'paid', 'shipped')),
  total decimal(12, 2) not null,
  meta json not null default '{}',
  created_at timestamptz not null default now()
);
create index orders_customer_id_created_at_idx on orders (customer_id, created_at);
```

## Sending rows to subjects, KV stores and search

After commit (never on rollback), at least once, in commit order:

```sql
select id, status, total from orders where id = $1 into subject 'orders.' || id || '.status';
select id, name, email from users into kv store users_by_email key email ttl interval '1 day';
select id, title, year from books into collection library.books;  -- <catalog>.<collection>; id column is the document id
delete from kv store users_by_email where key = $1;
delete from collection library.books where id = $1;
delete from collection library.books where id = any($1::text[]);  -- several ids; also id in (…)
delete from collection cms.page_docs where "pageId" = $1 and lang <> 'sv';  -- every match of a search filter
delete delayed where id = $1;                                     -- cancel a database-local delayed message atomically (also id in (…) / = any(…))
select id, subject, due_at, payload from _timers order by due_at; -- inspect pending database-local delayed messages (read-only)
```

`delete from collection <catalog>.<collection>` takes a lone `id = | in | = any`
(by id) or an `and` of `field = | <> | < | <= | > | >= <expr>` /
`field [not] in (…)` / `field = any(…)` / `field <> all(…)` conditions, emitted
as a SQL-like search `where` clause and executed via `DeleteWhere` after commit
(no `or`; quote mixed-case fields). `ldp-bun types` describes `select … into` and
these deletes (parameters, no columns).

`into subject <expr> [delay <expr>] [id <expr>]` (clauses in either order):
`delay <expr>` schedules a database-local timer inside the database's own
`_timers` table (an integer is seconds, or an interval up to 100 years; null or
0 publishes immediately; ACID with the SQL transaction and backed up to S3);
`id <expr>` sets an explicit message id (at most 255 UTF-8 bytes; null or empty
falls back to `<db>:<lsn>:<place>`) so collecting queues deduplicate by id and
delayed messages can be replaced in place or cancelled atomically via
`delete delayed where id = …` (and inspected with `select * from _timers`):
`select id from orders where id = $1 into subject 'orders.' || id || '.follow_up' delay interval '90 days' id 'follow_up:' || id`.

A subject is at most 255 bytes, a message at most `--max-payload`, and a
collection's document nests at most 127 levels.
Each row goes as a JSON object of its columns (or a lone `json` column as
is). The KV store or catalog must exist. Subject messages carry headers
`ldp-op` and `ldp-lsn` and a message id, so a queue collecting the subject
keeps each once.

**Triggers** keep them in step automatically (`after` row triggers, one
statement, `new` / `old` usable in FROM):

```sql
create trigger users_read_model after insert or update on users
  select id, name, email from new into kv store users_by_email key email;

create trigger order_status after update of status on orders
  when (old.status <> new.status)
  select new.id, old.status as was, new.status from new, old
  into subject 'orders.' || id || '.status';

create trigger books_search after insert or update on books
  select id, title, published_year as "publishedYear" from new into collection library.books;
create trigger books_search_gone after delete on books
  delete from collection library.books where id = old.id;
```

**Syncs** keep a collection (or a KV store: `into kv store k key <expr> [ttl
<expr>]`) equal to a query, for documents built from
several tables. Prefer one over triggers whenever a document reads more
than its own row: write the query once, for one row of the root table (the
alias, read like a trigger's `new`), and ldp finds which tables it reads,
rebuilds the affected rows' documents after every statement, sends only
the documents that changed and removes ids a row no longer makes (a
deleted, filtered-out or changed row):

```sql
create sync pages_search into collection cms.pages
  for each pages p where p.deleted_at is null
  as
  select p.id::text || '-en' as id, p.title, p.tags from p
  union all
  select p.id::text || '-' || t.language, t.title,
         array(select tt.name from unnest(p.tags) as tag
               join tag_translations tt on tt.tag_name = tag and tt.language = t.language)
  from p join page_translations t on t.page_id = p.id;

create sync user_summaries into kv store user_summaries key 'users/' || id  -- read models too
  for each users u
  as select u.id, u.name, (select count(*) from orders o where o.user_id = u.id) as orders from u;

refresh sync pages_search;   -- rebuild everything (also runs on create)
drop sync pages_search;      -- its documents stay
```

A change to another table rebuilds only the rows a condition ties it to:
an equality with a column of the row (`t.page_id = p.id`, also in
subqueries, CTEs and through other tables) or membership in one of its
arrays (`tt.tag_name = tag` with `tag` from `unnest(p.tags)`); index those
columns (an array column with `create index on pages (tags)`). A table no
condition ties to the row rebuilds every row on any change. The database
page's schema lists each sync and how it maps every table it reads.
Document ids must be unique across rows (23505 otherwise).

## Cross-database queries and syncs (within one namespace)

Databases in the same namespace can read each other using the `@` prefix
(`@db.table`, `@db.schema.table`, `@"my-db".table`, `@db.table.col`,
`row_to_json(@db.table)`). Cross-namespace references are not allowed;
writes stay inside one database (`INSERT`/`UPDATE`/`DELETE` targeting
`@other.table` fails with `0A000`, while reading `@other.table` inside a
single-database write, view, `select … into`, trigger, or `create sync` works):

```sql
-- Join across databases (from database `orders`, or at the namespace level)
select o.id, o.total, u.name
from orders o
join @users.profiles u on u.id = o.user_id
where o.id = $1;

-- Single-database write reading a sibling database
insert into daily_sales (day, currency, orders, revenue)
select created_at::date, currency, count(*), sum(total)
from @shop.orders group by 1, 2;

-- Cross-database sync, created in database `orders`: changes to @users.profiles
-- asynchronously rebuild the affected documents in collection crm.orders
create sync order_docs into collection crm.orders
  for each orders o
  as select o.id::text as id, o.total, u.name
     from o join @users.profiles u on u.id = o.user_id;
```

- **Cross-database syncs** still write only into a collection or KV store,
  never a table (copy rows with `insert … select … from @other.table`). The sync
  lives in its home database with its root table and may read sibling tables
  with `@db.`; changes there rebuild its documents asynchronously.
- **Namespace-level read-only SQL:** the HTTP API (`POST /v1/namespaces/{ns}/sql`,
  `/describe`) and binary protocol (`database = ""`) also accept read-only queries
  without a home database when every table carries `@db.`. Supports `stale: true`.
- **Protection:** a database referenced by another database's view, trigger, or
  sync cannot be deleted (`409 Conflict`), and watched tables/columns cannot be
  dropped or altered destructively (`2BP01`) until the sync is dropped.

## The cluster's own views

Namespace `_system`, database `cluster` (read only): `nodes`, `users`,
`tokens`, `grants`, `namespaces`, `kv_stores`, `queues`, `databases`, `shards`,
`catalogs`, `join_tokens`, `events`, `cluster`, `active_sessions`
(live in-flight operations and wait events on this node), and `wait_history`
(recent sampled AAS wait-event history on this node).

## Migrations

Both Tier-1 clients (and the `ldp-bun migrate` CLI) share one SQL-only format
and one history table (`_migrations`, keyed by `(scope, id)`), so Rust and Bun
run the exact same folders.

```text
migrations/
  001_create_users.up.sql
  001_create_users.down.sql
  002_add_bio.up.sql
  002_add_bio.down.sql
```

- Every migration is a paired `<id>.up.sql` **and** `<id>.down.sql`. Keep
  non-SQL resources (KV stores, queues, catalogs, collections) in declarative
  `admin().provision` / `ensureCollection` startup code rather than migrations so database restores converge.
- Subfolders are allowed and walked recursively (`migrations/2025/…`,
  `migrations/archive/…`): only file names count, so moving a migration
  between folders keeps its history. A pair stays in one folder and an ID
  appears once in the tree.
- **Scopes:** independent layers or services sharing one database (for example
  `service` and `management`) each use their own `scope` (`--scope <name>`,
  `[migrations.<scope>]` in `ldp.toml`, `.scope(...)` in Rust, or `scope` in
  Bun) with isolated numbering and histories in `_migrations`, defaulting to
  `"default"`.
- Ordered by the leading integer (`1` < `2` < `10` < `100`); two files in the
  same scope may not share it (`01_a` and `001_b`). Re-padding (`01_` → `001_`)
  is safe.
- Applied migrations are checksummed: **never edit, delete or insert before
  an applied migration**; write a new one.
- Optional first-line directives: `-- @transactional: false` (needed for
  `create index concurrently`), and in `.down.sql` only,
  `-- @destructive: <reason>` (refused unless destructive downs are allowed).
- Apply with `bunx ldp-bun migrate up` (also `status`, `down --steps N`, `--scope <name>`),
  from Rust with `Migrator` (in the app or a small migrate binary),
  or at startup from the client (runs under the database lock
  `migrations/<database>`, so several instances or scopes can start at once).
