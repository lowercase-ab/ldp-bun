# LDP search catalogs and collections

Part of the LDP skill ([SKILL.md]({{base}}/SKILL.md)). Read this next to your
client file; it covers search catalogs, SQL-aligned collection schemas,
documents, SQL-like queries, disjunctive facets, nested arrays, intra-catalog
joins, cross-catalog links, vector search and geo search.

Collections live inside explicit, named **catalogs** (mirroring SQL databases).
Each catalog is its own Raft group, memory footprint, and replication unit so
independent domains scale across different nodes without sharing one Raft log.
There is no implicit default catalog — create or ensure a catalog first.

Search is binary-first over the client protocol (`T_SEARCH_REQ` /
`T_SEARCH_RESP` / `T_SEARCH_CHUNK`, zero-copy stored document JSON passthrough
when unprojected, 0-hop routing per catalog across serving nodes) with a thin
JSON HTTP API under `/v1` on the data port (7422).

Roles: `read_only` searches and reads documents, `read_write` ensures and
deletes collections and writes/deletes documents, `admin` creates and deletes
catalogs.

## Catalogs and schema

Provision each catalog once as a namespace admin (web UI, `ldp admin catalog
create`, or `admin().provision`), and declare each collection's
whole schema inside it at application startup with a `read_write` token
(`client.setup(...)`, `client.catalog(cat).ensureCollection` /
`client.catalog(cat).ensure_collection`, `ldp collection -c <catalog> ensure`,
or `PUT /v1/namespaces/{ns}/catalogs/{catalog}/collections/{name}`). Collection
ensure is idempotent: `created` if missing, `unchanged` if equal (fields
compared by name, any order; nothing happens), `updated` otherwise (changed or
removed fields are dropped, new ones added, and every node reindexes in the
background while searches keep using the old index). Finish a rolling deploy
before restarting old instances, or they put the old schema back.

```json
{
  "fields": [
    { "name": "title",     "type": "text", "required": true, "locale": "en", "stem": true },
    { "name": "sku",       "type": "keyword", "required": true },
    { "name": "brand",     "type": "keyword", "facet": true, "caseInsensitive": true },
    { "name": "tags",      "type": "keyword[]", "facet": true },
    { "name": "price",     "type": "float", "sort": true, "facet": true },
    { "name": "createdAt", "type": "timestamptz", "sort": true, "facet": true },
    { "name": "inStock",   "type": "bool", "facet": true },
    { "name": "authorId",  "type": "keyword", "reference": "authors.id" },
    { "name": "location",  "type": "geopoint" },
    { "name": "embedding", "type": "vector(768)" },
    { "name": "prices",    "type": "json[]", "fields": [
      { "name": "priceListId", "type": "keyword", "facet": true, "required": true },
      { "name": "amount",      "type": "float", "sort": true }
    ] }
  ]
}
```

| Type | Use |
| --- | --- |
| `text` | full-text, relevance-ranked words (lowercased; `locale` + `stem: true` for Snowball stemming; `foldAccents: true` to strip accents) |
| `keyword` | exact values: ids, enums, tags. Case-sensitive unless `caseInsensitive: true` |
| `int`, `float` | 64-bit numbers; ranges, sort, facets (with numeric `stats`) |
| `bool` | filters, sort, facets |
| `timestamptz` | UTC timestamps (RFC 3339 string or Unix seconds); ranges, sort, facets (RFC 3339) |
| `geopoint` | `[lat, lng]` in degrees (`geopoint[]` for several points) |
| `vector(dims)` | client-computed embedding, `dims` ∈ 128, 256, 384, 512, 768, 1024, 1536, 2048, 3072, 4096 |
| `json[]` | correlated array of nested objects with declared sub-`fields` (top-level only, no nested `json[]`, `vector`, or `reference`) |
| `<scalar>[]` | multi-valued arrays (`keyword[]`, `int[]`, `float[]`, `bool[]`, `timestamptz[]`, `geopoint[]`, `text[]`) |

Options:
- All fields are **optional by default**; set `"required": true` when documents must supply a non-null value.
- `"sort": true` is required to sort on a field (single-valued, non-text fields only).
- `"facet": true` enables faceting (all scalar types except `text`, `geopoint`, `vector`).
- `"caseInsensitive": true` (`keyword` only), `"reference": "<collection>.<field>"` (`keyword` or `int`, **same catalog**), `"locale"` (BCP 47, e.g. `sv`, `de-AT`, `en`), `"collation": {"strength": "primary"|"secondary"|"tertiary"|"quaternary", "numeric": true}` (`keyword` with `locale`), `"stem": true` (`text` with `locale`), `"foldAccents": true` (`text`), `"fields": [...]` (`json[]`).

Single nested objects use dotted field names (`color.id`, `author.firstName`);
arrays of correlated objects use `json[]` with `fields`. Only declared fields
are searchable; other fields are stored and returned as is. Field names are
`camelCase`; catalog and collection names `snake_case` (collections plural).
`id` is reserved (string, 1–512 chars; auto-generated if omitted) and is not
declared.

Catalog & collection HTTP routes under `/v1/namespaces/{ns}`:
- `GET /catalogs` → `{"catalogs": [...]}`
- `PUT /catalogs/{catalog}` `{"tolerance"?, "readReplicas"?}` → `201` (`created`) or `200` (`updated` | `unchanged`) with `{"applied", "catalog"}`
- `DELETE /catalogs/{catalog}` → `200` (deleted) or `404`
- `GET /catalogs/{catalog}/collections` → `{"collections": [...]}`
- `GET /catalogs/{catalog}/collections/{name}` → collection info (`name`, `createdAt` in UTC RFC 3339, `fields`, `documents`, `segments`, `index_bytes`, `schema_version`, `reindexing`, `unfit_documents`, `unfit_example`)
- `PUT /catalogs/{catalog}/collections/{name}` `{"fields": [...]}` → `201` (`created`) or `200` (`updated` | `unchanged`) with `{"applied", "collection"}`
- `POST /catalogs/{catalog}/collections/{name}/schema/diff` `{"fields": [...]}` → non-mutating `SchemaDiff` (`read_only` allowed: `exists`, `inSync`, `schemaVersion`, `added`, `removed`, `changed`, `unchanged`, `reindexRequired`; also pure `diffCollectionSchema` / `diff_collection_schema` and `waitReady` / `wait_ready`)
- `DELETE /catalogs/{catalog}/collections/{name}` → `{"ok": true, "deleted": true|false}`

## Documents

| HTTP route (under `/v1/namespaces/{ns}/catalogs/{cat}`) | Binary handle (`client.catalog(cat).collection(c)`) | Does |
| --- | --- | --- |
| `POST /collections/{c}/documents` (JSON) | `upsert(doc)` | upsert one document (generates `id` if omitted) |
| `POST /collections/{c}/documents/import` (JSON array or NDJSON) | `import(docs)` | bulk upsert; answers `{"results": [{"ok", "id", "error"?}]}` |
| `GET /collections/{c}/documents/{id}` | `get(id)` | fetch one document |
| `PATCH /collections/{c}/documents/{id}` (JSON) | `patch(id, patch)` | shallow top-level merge (`null` removes a key) |
| `DELETE /collections/{c}/documents/{id}` | `delete(id)` | delete one document (or `POST /collections/{c}/documents/delete` with `{"id": "…"}` for IDs containing `/`; exact `.` and `..` IDs are forbidden) |
| `DELETE /collections/{c}/documents` (JSON: `{"where"?, "params"?, "q"?, "queryBy"?}`) | `deleteWhere` / `delete_where` | delete every matching document (all pages; `where` or non-`*` `q` required); answers `{"numDeleted"}` |

One document is at most 4 MiB by default (`--max-payload`), an HTTP import
request 64 MiB. A node at its search memory budget answers 507 (`SEARCH_MEMORY_FULL`)
to writes. Writes must fit the schema.

Keeping a collection in step with a database is best done in SQL: a
`create sync` when documents are built from several tables, or a trigger and
`select … into collection <catalog>.<collection>` for one table's rows (see
[sql.md]({{base}}/sql.md)).

## Searching

`POST /v1/namespaces/{ns}/catalogs/{cat}/collections/{c}/search` with a JSON
`SearchQuery` (or `client.catalog(cat).collection(c).search(query)` over binary)
returns:

```json
{
  "found": 42,
  "searchTimeMs": 2,
  "hits": [
    { "document": { "id": "1", "title": "Red shoe", "price": 59 }, "score": 3.14, "vectorDistance": 0.12, "geoDistanceMeters": { "location": 840 } }
  ],
  "facets": {
    "brand": { "counts": [{ "value": "acme", "count": 12, "selected": true }] },
    "price": { "counts": [{ "value": 59, "count": 4 }], "stats": { "min": 19, "max": 199, "sum": 1420, "avg": 33.8 } }
  }
}
```

### `SearchQuery` fields

| Field | Example |
| --- | --- |
| `q` | `"red shoe"` (`"*"` or omitted for all documents) |
| `query_by` | `["title", "description"]` (`text` or `keyword` fields; required when `q` is non-empty and not `"*"`) |
| `where` | `"price < $1 and brand = any($2) and inStock = true"` |
| `params` | `[100, ["acme", "zeta"]]` (1-indexed `$1`, `$2`, …) |
| `sort` | `["price asc", "score desc"]` (up to 3 keys; fields need `sort: true`, `id` does not) |
| `vector` | `{"field": "embedding", "values": [0.12, -0.4, ...]}` |
| `include` | `["title", "price"]`, `["*"]`, or `{"field": "prices", "where": "priceListId = $1", "fields": ["amount"]}` |
| `exclude` | `["embedding"]` (omit heavy fields) |
| `join` | `["authors"]` or `[{"collection": "authors", "where": "country = 'SE'", "fields": ["name"]}]` (same catalog) |
| `link` | `[{"catalog": "crm", "collection": "customers", "from": "customerId", "to": "id", "as": "customer", "fields": ["name", "tier"]}]` (cross-catalog result linking) |
| `facets` | `["brand", {"field": "category", "selected": ["shoes"], "limit": 20, "prefix": "sh", "returnParent": true}]` |
| `limit` | `20` (default `10`, max `250`, `5_000` when `sort` is `id` alone; `0` for `found` and `facets` only) |
| `offset` | `0` (`offset + limit ≤ 10_000`; to read more, see *Reading a whole collection*) |
| `snapshot` | id of a snapshot of the catalog to search in |

### `where` filter syntax

SQL-like predicates with 1-indexed positional `params` (`$1`, `$2`, …):

- **Boolean logic**: `and`, `or`, `(...)`
- **Comparisons**: `=`, `!=` / `<>`, `<`, `<=`, `>`, `>=` (`<`..`>=` on `int`, `float`, `timestamptz`, and `id` in byte order)
- **Sets & ranges**: `in (...)`, `not in (...)`, `= any($1)`, `!= all($1)` / `<> all($1)`, `between a and b`
- **Nulls**: `is null`, `is not null`
- **Strings**: single-quoted (`'O''Brien'`), double quotes for unusual identifiers (`"my-field"`). Values from outside always go in `$1` parameters (or `bind`, see *Untrusted input* in [SKILL.md]({{base}}/SKILL.md)).
- **Geo**: `within(location, 59.33, 18.07, '5 km')` (`m`, `km`, `mi`, or metres as a number), `within_polygon(location, lat1, lng1, lat2, lng2, lat3, lng3, ...)`
- **Correlated scopes**: `name(inner_where)` filters either a `json[]` nested array (a single element must satisfy `inner_where`) or a joined collection (`authors(country = 'SE')`).

### Sorting

Up to 3 sort keys in `sort`:
- Regular field (`sort: true`): `"price asc"`, `"createdAt desc"`, `"name asc"` (uses `locale`/`collation` if declared)
- Document id: `"id asc"`, `"id desc"` (byte order; no `sort: true` needed)
- Relevance: `"score desc"` (default when `q` is set)
- Vector: `"vector_distance asc"` (default when `vector` is set)
- Geo: `"distance(location, 59.33, 18.07) asc"` (populates `geo_distance_meters`)
- Correlated nested (`json[]`): `"prices(priceListId = $1).amount asc"` (sorts by the matching element's `amount`; sub-field must have `sort: true`)
- Joined collection (same catalog): `"authors:country asc"`
- Random: `"random()"`, `"random('seed')"`, or `"random('seed', field)"` (deterministic FNV-1a + splitmix64 ordering using `_id`, `id`, or a scalar `keyword`/`int` field without requiring `sort: true`)

### Native disjunctive facets

Each entry in `facets` is either a field name (`"brand"`, `"prices.priceListId"`)
or an object:

```json
{
  "field": "category",
  "collection": "authors",
  "selected": ["shoes"],
  "limit": 20,
  "prefix": "sh",
  "returnParent": true
}
```

- Hits match `where` **and** every facet's `selected` values.
- Each facet with `selected` values is counted against `where` **and** all
  *other* facets' `selected` values (excluding its own selection), so users can
  switch or multi-select values in a facet without losing the other options.
  Selected counts are marked `"selected": true`.
- `returnParent: true` attaches the containing object (`color.id` → `color`
  object, or the related document for a joined facet) to each count's `parent`.
- Numeric (`int`, `float`) facets include `stats: { min, max, sum, avg }`.
- Response `facets` keys are `"field"`, `"collection:field"`, or `"nested.field"`.

### Joins, cross-catalog links, and nested `json[]`

- **Intra-catalog joins** work in both directions through `reference` fields
  within the same catalog (up to 4 deep): filter with
  `where: "authors(country = 'SE')"`, embed related docs with `join: ["authors"]`
  or `join: [{"collection": "authors", "where": "...", "fields": ["name"]}]`,
  sort with `sort: ["authors:country asc"]`, facet with
  `facets: [{"collection": "authors", "field": "country", "selected": ["SE"]}]`
  (including nested sub-fields on joined collections, e.g. `field: "fields.keyword_value"`).
- **Cross-catalog result linking (`link`)** enriches the returned page of hits
  with matching documents from another catalog in the same namespace (no schema
  `reference` required):
  ```json
  "link": [{
    "catalog": "crm",
    "collection": "customers",
    "from": "customerId",
    "to": "id",
    "as": "customer",
    "where": "tier = 'member'",
    "fields": ["name", "tier"]
  }]
  ```
  `from` accepts dotted paths including through arrays (`"items.productId"`).
  `to` defaults to `"id"`; `as` defaults to `collection`. When `from` is a
  scalar and `to` is `"id"`, the linked object (or `null` if absent) is
  embedded directly; otherwise an array of matching documents is embedded.
  Linking runs after primary filtering, sorting, faceting, and pagination, so
  filtering, sorting, or faceting on linked fields requires putting those
  collections in the same catalog.
- **Nested `json[]`**: search text/keyword sub-fields with `queryBy: ["fields.text_value"]`,
  filter with `where: "prices(priceListId = $1 and amount < $2)"`,
  sort with `sort: ["prices(priceListId = $1).amount asc"]`, facet with
  `facets: ["prices.priceListId"]`, and return only matching child elements with
  `include: ["*", {"field": "prices", "where": "priceListId = $1", "fields": ["amount"]}]`.

### Vector search

`vector: {"field": "embedding", "values": [0.12, -0.4, ...]}` ranks documents
that have a vector by exact cosine distance (`vector_distance` on each hit),
combined with `q`, `where`, joins and facets. LDP never computes embeddings;
exclude the raw vector from hits with `exclude: ["embedding"]`.

### Reading a whole collection

`offset` stops at 10,000. To export or walk a collection of any size, page by
`id` in a **snapshot** of the catalog, until a page is **empty** (a long page
may hold fewer hits than `limit` before the end):

```ts
await client.catalog('storefront').snapshot(async (snap) => {
  const products = snap.collection('products');
  for (let last = ''; ; ) {
    const { hits } = await products.search({ where: 'id > $1', params: [last], sort: ['id'], limit: 5000 });
    if (hits.length === 0) break;
    // write the page …
    last = hits.at(-1)!.document.id as string;
  }
});
```

Rust: `let snap = catalog.snapshot().await?`, `snap.search("products", &query).await?`,
`snap.close().await?`. HTTP: `POST /v1/namespaces/{ns}/catalogs/{cat}/snapshots`
(→ `{"snapshot", "idleTimeoutMs"}`), `"snapshot"` in the search body, `DELETE …/snapshots/{id}`.

Every search in it sees the catalog's collections as they were, whatever is
written meanwhile (documents embedded with `link` are read as they are now).
It needs only `read_only`. It ends 60 seconds after its last search, when its
node runs short of memory, and when that node restarts. Searches then fail
with 404 `the snapshot has ended`: take a new one and start the export over.
Outside a snapshot the same paging works, but may miss or include what is
written meanwhile.

### Multi-search

Run up to 50 queries in one round trip: `POST /v1/namespaces/{ns}/multi_search`
(or `POST /v1/multi_search` across namespaces, or `client.multiSearch` /
`client.multi_search`). Every item names its `catalog` and `collection`:

```json
{
  "searches": [
    { "catalog": "storefront", "collection": "products", "q": "shoe", "queryBy": ["title"], "limit": 5 },
    { "namespace": "other", "catalog": "shop", "collection": "brands", "limit": 5 }
  ]
}
```
