// `ldp-bun types`: build-time SQL query verifier and TypeScript declaration
// generator for Bun/TypeScript apps.
//
// Scans `.ts`/`.tsx`/`.mts` files for `sql(...)` calls (`sql('...')` on the
// default database, `sql('db', '...')` on another) and `.sql` files (not
// `*.up.sql` / `*.down.sql` migrations), checks every statement against a
// running server's `POST /v1/namespaces/{ns}/databases/{db}/describe` (or
// `.ldp/queries.json` with `--offline`), and writes `.ldp/queries.d.ts` +
// `.ldp/queries.sql.d.ts` (and `.ldp/queries.json` with `--prepare`).
//
// Needs only the server's HTTP data port, never the `ldp` binary, so it works
// the same against a server in Docker, on another host, or in CI (offline).
// `.ldp/queries.json` is the same cache the Rust `query!` macros read.

import {
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  realpathSync,
  renameSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { dirname, isAbsolute, join, relative } from 'node:path';
import { Client } from '../client.ts';
import { parseCatalogList, parseSyncsStatus } from '../resources.ts';
import { type SimHarness, useSim } from '../testing.ts';
import type { CollectionInfo, FieldSpec, SyncsStatus } from '../types.ts';
import { byteCompare, type DevConfig, detectBunModule, envOpt, envTruthy, loadDevConfig } from './config.ts';
import { type MigrateTarget, resolveTargets } from './migrate.ts';
import {
  type Diagnostic,
  discoverQueries,
  type ExtractedInlineQuery,
  type ExtractedSqlFile,
  listWatchedFiles,
  parseSqlDirective,
  toPosix,
} from './scan.ts';

export type IntMode = 'number' | 'bigint' | 'string';

export interface DescribedParam {
  index: number;
  type: string;
  /** Whether the SQL accepts `NULL` for this parameter (omitted in older caches, treated as `true`). */
  nullable?: boolean;
}

export interface DescribedColumn {
  name: string;
  type: string;
  nullable: boolean;
  typeOverride?: string;
}

export interface DescribedQuery {
  sql: string;
  params: DescribedParam[];
  columns: DescribedColumn[];
  readOnly: boolean;
}

export interface CachedSync {
  name: string;
  targetKind: string;
  target: string;
  catalog?: string;
  collection?: string;
  columns: DescribedColumn[];
}

export interface CachedCollection {
  name: string;
  fields: FieldSpec[];
}

/** `.ldp/queries.json`: database → SHA-256 of the raw SQL → description (plus optional syncs/collections). */
export interface QueryCacheFile {
  version: number;
  defaultDatabase?: string;
  queries: Record<string, Record<string, DescribedQuery>>;
  syncs?: Record<string, Record<string, CachedSync>>;
  collections?: Record<string, Record<string, CachedCollection>>;
}

/** Options of `generateTypes` (the CLI flags; each overrides `ldp.toml` / `LDP_*`). */
export interface TypesOptions {
  /** Working directory (default `process.cwd()`); `ldp.toml` is found walking up from it. */
  cwd?: string;
  /** Path to `ldp.toml`. */
  config?: string;
  /**
   * Data HTTP URL: describe over HTTP instead of the client protocol (for
   * nodes from before describe joined it). Not needed otherwise.
   */
  url?: string;
  /** Connection string (`LDP_SEEDS`, `seeds` in ldp.toml). */
  seeds?: string[];
  namespace?: string;
  /** API token (`LDP_TOKEN`). */
  token?: string;
  /** Default SQL database (`LDP_DATABASE`). */
  database?: string;
  /** JS/TS type of SQL `int` (`[bun].int`, default `number`). */
  int?: string;
  /** Directories or files to scan (default `[bun].include`, `src`, or `.`). */
  include?: string[];
  /** Output `.d.ts` (default `.ldp/queries.d.ts`). */
  out?: string;
  /** Offline query cache (default `.ldp/queries.json`). */
  cache?: string;
  /** Module specifier to augment (default `ldp` or `ldp-bun` from package.json). */
  module?: string;
  /** File exporting custom TS types used in `as :Type` overrides. */
  types?: string;
  /** Write or refresh the offline query cache. */
  prepare?: boolean;
  /** Use the offline cache instead of the server. */
  offline?: boolean;
  /** Report out-of-date files without writing them. */
  check?: boolean;
  /**
   * Describe against `ldp simulate` (`useSim`: attaches to `LDP_SIM_URL` if set,
   * otherwise uses a local `ldp` binary or an ephemeral Docker container),
   * automatically provisioning databases and applying migrations from `ldp.toml`.
   */
  sim?: boolean;
  /** Explicit path to the `ldp` binary when `sim` is enabled. */
  simBin?: string;
  /** Docker image override when `sim` launches an ephemeral container. */
  simImage?: string;
  /** Override migrations directory when `sim` is enabled. */
  migrationsDir?: string;
}

export interface ResolvedTypesConfig {
  baseDir: string;
  tomlPath?: string;
  /** The data port's URL, when set (`--url`, `LDP_URL`, `url` in ldp.toml). */
  url?: string;
  /** `--url` was given: describe over HTTP only. */
  urlForced: boolean;
  seeds: string[];
  /** Seeds were configured (not the `127.0.0.1:7423` default). */
  seedsSet: boolean;
  namespace?: string;
  token?: string;
  database?: string;
  cachePath: string;
  outPath: string;
  intMode: IntMode;
  include: string[];
  moduleName: string;
  typesFile?: string;
  offline: boolean;
  prepare: boolean;
  check: boolean;
  sim: boolean;
  simBin?: string;
  simImage?: string;
  migrationTargets: MigrateTarget[];
}

export interface TypesResult {
  queryCount: number;
  fileCount: number;
  dtsChanged: boolean;
  cacheChanged: boolean;
  diagnostics: Diagnostic[];
  warnings?: string[];
}

function parseIntMode(raw: string): IntMode {
  const v = raw.trim();
  if (v === 'number' || v === 'bigint' || v === 'string') return v;
  throw new Error(`invalid int mode '${v}' (expected 'number' | 'bigint' | 'string')`);
}

function resolveSimMigrationTargets(dev: DevConfig, cwd: string, opts: TypesOptions): MigrateTarget[] {
  if (!opts.sim && !(envTruthy('LDP_SIM') ?? false)) return [];
  const explicitDir = opts.migrationsDir;
  if (explicitDir !== undefined) {
    const targets = resolveTargets(dev, cwd, opts.database, undefined, explicitDir);
    for (const t of targets) {
      if (!existsSync(t.dir) || !statSync(t.dir).isDirectory()) {
        throw new Error(`migrations directory '${t.dir}' does not exist`);
      }
    }
    return targets;
  }
  const hasExplicitConfig = dev.migrationScopes.size > 0 || dev.migrations !== undefined;
  let targets: MigrateTarget[];
  try {
    targets = resolveTargets(dev, cwd, opts.database, undefined, undefined);
  } catch (err) {
    if (hasExplicitConfig) throw err;
    return [];
  }
  if (hasExplicitConfig) return targets;
  return targets.filter((t) => existsSync(t.dir) && statSync(t.dir).isDirectory());
}

export function resolveTypesConfig(opts: TypesOptions = {}): ResolvedTypesConfig {
  const cwd = opts.cwd ?? process.cwd();
  const dev = loadDevConfig(cwd, opts.config);
  const abs = (p: string) => (isAbsolute(p) ? p : join(cwd, p));
  const include = opts.include?.length
    ? opts.include
    : (dev.bun.include ?? (existsSync(join(dev.baseDir, 'src')) ? ['src'] : ['.']));
  const sim = !!opts.sim || (envTruthy('LDP_SIM') ?? false);
  return {
    baseDir: dev.baseDir,
    tomlPath: dev.tomlPath,
    url: opts.url ?? dev.url,
    urlForced: opts.url !== undefined,
    seeds: opts.seeds?.length ? opts.seeds : dev.seeds,
    seedsSet: !!opts.seeds?.length || dev.seedsSet,
    namespace: opts.namespace ?? dev.namespace,
    token: opts.token ?? dev.token,
    database: opts.database ?? dev.database,
    cachePath: opts.cache ? abs(opts.cache) : dev.cachePath,
    outPath: opts.out ? abs(opts.out) : (dev.bun.out ?? join(dev.baseDir, '.ldp', 'queries.d.ts')),
    intMode: parseIntMode(opts.int ?? dev.bun.int ?? 'number'),
    include,
    moduleName: opts.module ?? detectBunModule(dev),
    typesFile: opts.types ? abs(opts.types) : dev.bun.types,
    offline: !!opts.offline || dev.offline,
    prepare: !!opts.prepare || (envTruthy('LDP_PREPARE') ?? false),
    check: !!opts.check,
    sim,
    simBin: opts.simBin,
    simImage: opts.simImage,
    migrationTargets: resolveSimMigrationTargets(dev, cwd, opts),
  };
}

/**
 * Collapse runs of ASCII whitespace (`[ \t\r\n]+`) to a single space and trim.
 * Matches `NormalizeSql<S>` in `typed.ts` and `normalize_sql` in Rust
 * `ldp-client-macros`. Used only for registry/cache keys — never sent to SQL.
 */
export function normalizeSql(rawSql: string): string {
  return rawSql.replace(/[ \t\r\n]+/g, ' ').trim();
}

export function sha256Hex(rawSql: string): string {
  return new Bun.CryptoHasher('sha256').update(rawSql).digest('hex');
}

/** Percent-encode a URL path segment (RFC 3986 unreserved characters kept). */
function encodeSegment(s: string): string {
  let out = '';
  for (const b of Buffer.from(s)) {
    const c = String.fromCharCode(b);
    out += /[A-Za-z0-9\-_.~]/.test(c) ? c : `%${b.toString(16).toUpperCase().padStart(2, '0')}`;
  }
  return out;
}

/** Keep only the known fields, in a fixed order (stable cache files). */
function normalizeDescribed(d: DescribedQuery): DescribedQuery {
  return {
    sql: d.sql,
    params: (d.params ?? []).map((p) => {
      const param: DescribedParam = { index: p.index, type: p.type };
      if (p.nullable !== undefined) param.nullable = p.nullable;
      return param;
    }),
    columns: (d.columns ?? []).map((c) => {
      const col: DescribedColumn = { name: c.name, type: c.type, nullable: c.nullable };
      if (c.typeOverride !== undefined && c.typeOverride !== null) col.typeOverride = c.typeOverride;
      return col;
    }),
    readOnly: d.readOnly,
  };
}

/** Describe one statement over a data-port URL; rejects with a diagnostic message. */
export async function describeLive(
  url: string,
  namespace: string,
  token: string,
  database: string,
  sql: string,
): Promise<DescribedQuery> {
  const base = url.replace(/\/+$/, '');
  const endpoint =
    database === ''
      ? `${base}/v1/namespaces/${encodeSegment(namespace)}/describe`
      : `${base}/v1/namespaces/${encodeSegment(namespace)}/databases/${encodeSegment(database)}/describe`;
  let res: Response;
  try {
    res = await fetch(endpoint, {
      method: 'POST',
      headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
      body: JSON.stringify({ sql }),
      signal: AbortSignal.timeout(15_000),
    });
  } catch (e) {
    throw new Error(
      `cannot reach ldp server at ${base}: ${(e as Error)?.message ?? e} (run with --offline to use .ldp/queries.json)`,
    );
  }
  let text: string;
  try {
    text = await res.text();
  } catch (e) {
    throw new Error(`failed to read /describe response from ${base}: ${(e as Error)?.message ?? e}`);
  }
  return describeAnswer(res.status, text, database);
}

/** The admin path of describe over the client protocol. */
export function describePath(database: string): string {
  return database === '' ? '/describe' : `/databases/${encodeSegment(database)}/describe`;
}

/** A describe answer (the same over HTTP and the client protocol). */
export function describeAnswer(status: number, text: string, database: string): DescribedQuery {
  if (status >= 200 && status < 300) {
    try {
      return normalizeDescribed(JSON.parse(text) as DescribedQuery);
    } catch (e) {
      throw new Error(`invalid describe JSON response on database '${database}': ${(e as Error)?.message ?? e}`);
    }
  }
  let body: { error?: unknown; code?: unknown } | undefined;
  try {
    body = JSON.parse(text);
  } catch {
    body = undefined;
  }
  if (body && typeof body.error === 'string') {
    const code = typeof body.code === 'string' ? body.code : '';
    const hint =
      code === '42P01' || code === '42703'
        ? ' (hint: if you added new migrations, apply them first with `ldp-bun migrate up`)'
        : '';
    throw new Error(
      code
        ? `SQL error [${code}] on database '${database}': ${body.error}${hint}`
        : `SQL error on database '${database}': ${body.error}`,
    );
  }
  throw new Error(`SQL error on database '${database}': ${text === '' ? `status ${status}` : text}`);
}

/** Describes statements, syncs, and collections on a live node. */
interface Describer {
  describe(database: string, sql: string): Promise<DescribedQuery>;
  listSyncs?(database: string): Promise<SyncsStatus | null>;
  listCatalogs?(): Promise<string[]>;
  listCollections?(catalog: string): Promise<CollectionInfo[]>;
  close(): Promise<void>;
}

/**
 * Describe over the client protocol to a node the connection string names
 * (all a project configures); over HTTP only with `--url`, or with a data-port
 * URL and no seeds (older setups), or when the node is too old to describe
 * over the client protocol (it answers 404, and a URL is set).
 */
export async function openDescriber(cfg: ResolvedTypesConfig, namespace: string, token: string): Promise<Describer> {
  const url = cfg.url;
  const overHttp = (u: string): Describer => {
    const base = u.replace(/\/+$/, '');
    const nsSeg = encodeSegment(namespace);
    const httpGet = async (subpath: string): Promise<{ status: number; ok: boolean; text: string }> => {
      const res = await fetch(`${base}/v1/namespaces/${nsSeg}${subpath}`, {
        method: 'GET',
        headers: { authorization: `Bearer ${token}` },
        signal: AbortSignal.timeout(15_000),
      });
      return { status: res.status, ok: res.ok, text: await res.text() };
    };
    return {
      describe: (database, sql) => describeLive(u, namespace, token, database, sql),
      async listSyncs(database) {
        const res = await httpGet(`/databases/${encodeSegment(database)}/syncs`);
        if (res.status === 404) return null;
        if (!res.ok) throw new Error(`failed to inspect syncs on database '${database}': status ${res.status}`);
        return parseSyncsStatus(JSON.parse(res.text));
      },
      async listCatalogs() {
        const res = await httpGet('/catalogs');
        if (res.status === 404) return [];
        if (!res.ok) throw new Error(`failed to list catalogs: status ${res.status}`);
        return parseCatalogList(JSON.parse(res.text)).map((c) => c.name);
      },
      async listCollections(catalog) {
        const res = await httpGet(`/catalogs/${encodeSegment(catalog)}/collections`);
        if (res.status === 404) return [];
        if (!res.ok) throw new Error(`failed to list collections in catalog '${catalog}': status ${res.status}`);
        const data = JSON.parse(res.text) as { collections?: CollectionInfo[] };
        return data.collections ?? [];
      },
      close: async () => {},
    };
  };
  if (url !== undefined && (cfg.urlForced || !cfg.seedsSet)) return overHttp(url);
  let client: Client;
  try {
    client = await Client.connect({
      seeds: cfg.seeds,
      pin: envOpt('LDP_PIN'),
      namespace,
      token,
      name: 'ldp-bun-types',
    });
  } catch (e) {
    throw new Error(
      `cannot connect to ldp at ${cfg.seeds.join(',')}: ${(e as Error)?.message ?? e} (set LDP_SEEDS to the connection string with its ?pin=, or run with --offline to use .ldp/queries.json)`,
    );
  }
  let fallback: Describer | undefined;
  return {
    async describe(database, sql) {
      if (fallback) return fallback.describe(database, sql);
      const answer = await client.adminRequest('POST', describePath(database), { sql });
      if (answer.status === 404 && url !== undefined) {
        fallback = overHttp(url);
        return fallback.describe(database, sql);
      }
      return describeAnswer(answer.status, answer.text(), database);
    },
    async listSyncs(database) {
      if (fallback?.listSyncs) return fallback.listSyncs(database);
      const answer = await client.adminRequest('GET', `/databases/${encodeSegment(database)}/syncs`);
      if (answer.status === 404) {
        if (url !== undefined) {
          fallback ??= overHttp(url);
          return fallback.listSyncs!(database);
        }
        return null;
      }
      if (!answer.ok) throw new Error(`failed to inspect syncs on database '${database}': status ${answer.status}`);
      return parseSyncsStatus(JSON.parse(answer.text()));
    },
    async listCatalogs() {
      if (fallback?.listCatalogs) return fallback.listCatalogs();
      const answer = await client.adminRequest('GET', '/catalogs');
      if (answer.status === 404) {
        if (url !== undefined) {
          fallback ??= overHttp(url);
          return fallback.listCatalogs!();
        }
        return [];
      }
      if (!answer.ok) throw new Error(`failed to list catalogs: status ${answer.status}`);
      return parseCatalogList(JSON.parse(answer.text())).map((c) => c.name);
    },
    async listCollections(catalog) {
      if (fallback?.listCollections) return fallback.listCollections(catalog);
      try {
        return await client.catalog(catalog).listCollections();
      } catch (e) {
        const msg = (e as Error)?.message ?? '';
        if ((e as { notFound?: boolean })?.notFound || /not found/i.test(msg)) return [];
        throw e;
      }
    },
    close: () => client.close(),
  };
}

function loadOfflineCache(cachePath: string): QueryCacheFile {
  if (!existsSync(cachePath) || !statSync(cachePath).isFile()) {
    throw new Error(
      `offline mode enabled, but query cache '${cachePath}' does not exist. Run \`ldp-bun types --prepare\` against a dev server first.`,
    );
  }
  let text: string;
  try {
    text = readFileSync(cachePath, 'utf8');
  } catch (e) {
    throw new Error(`cannot read query cache '${cachePath}': ${(e as Error)?.message ?? e}`);
  }
  try {
    const parsed = JSON.parse(text) as QueryCacheFile;
    if (typeof parsed.version !== 'number') throw new Error('missing field `version`');
    parsed.queries ??= {};
    return parsed;
  } catch (e) {
    throw new Error(`invalid query cache '${cachePath}': ${(e as Error)?.message ?? e}`);
  }
}

/** Write `content` to `path` atomically unless unchanged; with `dryRun` only report the change. */
function writeIfChanged(path: string, content: string, dryRun: boolean): boolean {
  try {
    if (readFileSync(path, 'utf8') === content) return false;
  } catch {
    // missing
  }
  if (dryRun) return true;
  mkdirSync(dirname(path), { recursive: true });
  const tmp = `${path}.tmp-${process.pid}`;
  writeFileSync(tmp, content);
  renameSync(tmp, path);
  return true;
}

// --- `.d.ts` rendering -----------------------------------------------------------

const BUILTIN_TS_TYPES = new Set([
  'string',
  'number',
  'bigint',
  'boolean',
  'unknown',
  'any',
  'void',
  'never',
  'null',
  'undefined',
  'object',
  'readonly',
  'true',
  'false',
  'Uint8Array',
  'Date',
  'Array',
  'ReadonlyArray',
  'Record',
  'Partial',
  'Required',
  'Readonly',
  'Pick',
  'Omit',
  'Exclude',
  'Extract',
  'NonNullable',
]);

const jsonStr = (s: string) => JSON.stringify(s);

export function sqlParamToTs(sqlType: string, intMode: IntMode): string {
  if (sqlType.endsWith('[]')) {
    const inner = sqlParamToTs(sqlType.slice(0, -2), intMode);
    return `readonly ${inner.includes('|') ? `(${inner})` : inner}[]`;
  }
  switch (sqlType) {
    case 'bool':
      return 'boolean';
    case 'int':
      return intMode === 'string' ? 'string | number | bigint' : 'number | bigint';
    case 'float':
      return 'number';
    case 'text':
    case 'uuid':
    case 'decimal':
    case 'date':
    case 'time':
    case 'interval':
      return 'string';
    case 'timestamp':
    case 'timestamptz':
      return 'string | Date';
    case 'bytes':
      return 'Uint8Array';
    default:
      return 'unknown';
  }
}

export function sqlColumnBaseToTs(sqlType: string, intMode: IntMode): string {
  if (sqlType.endsWith('[]')) return `${sqlColumnBaseToTs(sqlType.slice(0, -2), intMode)}[]`;
  switch (sqlType) {
    case 'bool':
      return 'boolean';
    case 'int':
      return intMode;
    case 'float':
      return 'number';
    case 'text':
    case 'uuid':
    case 'decimal':
    case 'date':
    case 'time':
    case 'interval':
      return 'string';
    case 'timestamp':
    case 'timestamptz':
      return 'Date';
    case 'bytes':
      return 'Uint8Array';
    default:
      return 'unknown';
  }
}

// Match single/double-quoted string literals (ignored) or identifiers (optionally after `.`,
// where member names like `Ns.MyType` belong to the namespace rather than top-level imports).
const TS_TYPE_TOKEN_RE = /'(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*"|(\.)?([A-Za-z_][A-Za-z0-9_]*)/g;

function collectCustomTypeRefs(typeExpr: string, out: Set<string>): void {
  for (const m of typeExpr.matchAll(TS_TYPE_TOKEN_RE)) {
    const dot = m[1];
    const id = m[2];
    if (id !== undefined && dot === undefined && !BUILTIN_TS_TYPES.has(id)) out.add(id);
  }
}

function rewriteCustomTypeRefsInline(typeExpr: string, relTypesPath: string): string {
  return typeExpr.replace(TS_TYPE_TOKEN_RE, (full, dot: string | undefined, id: string | undefined) => {
    if (id === undefined || dot !== undefined || BUILTIN_TS_TYPES.has(id)) return full;
    return `import(${jsonStr(relTypesPath)}).${id}`;
  });
}

function nullable(base: string, isNullable: boolean): string {
  if (!isNullable) return base;
  return base.includes('|') ? `(${base}) | null` : `${base} | null`;
}

/** Column type for the module augmentation (custom types imported at the top). */
function columnToTs(col: DescribedColumn, intMode: IntMode, customTypes: Set<string>): string {
  let base: string;
  if (col.typeOverride !== undefined) {
    base = col.typeOverride.trim();
    collectCustomTypeRefs(base, customTypes);
  } else {
    base = sqlColumnBaseToTs(col.type, intMode);
  }
  return nullable(base, col.nullable);
}

/** Column type for an ambient `.sql` module (custom types as inline `import()`). */
function columnToTsInline(
  col: DescribedColumn,
  intMode: IntMode,
  relTypesPath: string | undefined,
  customTypes?: Set<string>,
): string {
  let base: string;
  if (col.typeOverride !== undefined) {
    const t = col.typeOverride.trim();
    if (customTypes) collectCustomTypeRefs(t, customTypes);
    base = relTypesPath !== undefined ? rewriteCustomTypeRefsInline(t, relTypesPath) : t;
  } else {
    base = sqlColumnBaseToTs(col.type, intMode);
  }
  return nullable(base, col.nullable);
}

const isValidTsIdent = (name: string) => /^[A-Za-z_$][A-Za-z0-9_$]*$/.test(name);
const propKey = (name: string) => (isValidTsIdent(name) ? name : jsonStr(name));

function rowType(cols: readonly DescribedColumn[], colTs: (c: DescribedColumn) => string): string {
  if (cols.length === 0) return 'Record<string, never>';
  return `{ ${cols.map((c) => `${propKey(c.name)}: ${colTs(c)}`).join('; ')} }`;
}

function paramsTuple(desc: DescribedQuery, intMode: IntMode): string {
  if (desc.params.length === 0) return '[]';
  return `[${desc.params
    .map((p) => {
      const base = sqlParamToTs(p.type, intMode);
      return p.nullable === false ? base : `${base} | null`;
    })
    .join(', ')}]`;
}

function scalarType(desc: DescribedQuery, colTs: (c: DescribedColumn) => string): string {
  return desc.columns.length === 1 ? colTs(desc.columns[0]!) : 'never';
}

export function sqlFilesDtsPath(outPath: string): string {
  return outPath.endsWith('.d.ts') ? `${outPath.slice(0, -5)}.sql.d.ts` : `${outPath}.sql.d.ts`;
}

function relativeFrom(fromDir: string, to: string): string {
  return toPosix(relative(fromDir, to));
}

export interface TypegenExtras {
  syncs?: Map<string, Map<string, CachedSync>>;
  collections?: Map<string, Map<string, CachedCollection>>;
}

function searchScalarToTs(base: string): string {
  switch (base) {
    case 'text':
    case 'keyword':
    case 'timestamptz':
      return 'string';
    case 'int':
    case 'float':
      return 'number';
    case 'bool':
      return 'boolean';
    case 'geopoint':
      return '[number, number]';
    default:
      return base.startsWith('vector(') ? 'number[]' : 'unknown';
  }
}

function searchFieldTypeToTs(f: FieldSpec): string {
  if (f.type === 'json[]') {
    if (!f.fields || f.fields.length === 0) return 'Record<string, unknown>[]';
    return `${renderSearchFieldsObject(f.fields, false)}[]`;
  }
  if (f.type.endsWith('[]')) return `${searchScalarToTs(f.type.slice(0, -2))}[]`;
  return searchScalarToTs(f.type);
}

interface FieldTreeNode {
  required: boolean;
  leaf?: string;
  children?: Map<string, FieldTreeNode>;
}

function renderFieldTree(tree: Map<string, FieldTreeNode>): string {
  const parts: string[] = [];
  for (const key of [...tree.keys()].sort(byteCompare)) {
    const node = tree.get(key)!;
    const opt = node.required ? '' : '?';
    if (node.children && node.children.size > 0) {
      parts.push(`${propKey(key)}${opt}: ${renderFieldTree(node.children)}`);
    } else {
      parts.push(`${propKey(key)}${opt}: ${node.leaf ?? 'unknown'}`);
    }
  }
  return `{ ${parts.join('; ')} }`;
}

function renderSearchFieldsObject(fields: readonly FieldSpec[], includeId: boolean): string {
  const root = new Map<string, FieldTreeNode>();
  if (includeId) {
    root.set('id', { required: true, leaf: 'string' });
  }
  for (const f of fields) {
    const segments = f.name.split('.');
    let cur = root;
    for (let i = 0; i < segments.length; i++) {
      const seg = segments[i]!;
      const isLast = i === segments.length - 1;
      let node = cur.get(seg);
      if (!node) {
        node = { required: Boolean(f.required) };
        cur.set(seg, node);
      } else if (f.required) {
        node.required = true;
      }
      if (isLast) {
        node.leaf = searchFieldTypeToTs(f);
      } else {
        node.children ??= new Map();
        cur = node.children;
      }
    }
  }
  return renderFieldTree(root);
}

function syncJsonBaseToTs(sqlType: string): string {
  if (sqlType.endsWith('[]')) return `${syncJsonBaseToTs(sqlType.slice(0, -2))}[]`;
  switch (sqlType) {
    case 'bool':
      return 'boolean';
    case 'int':
    case 'float':
      return 'number';
    case 'json':
      return 'unknown';
    default:
      return 'string';
  }
}

function syncColumnToTs(
  col: DescribedColumn,
  targetKind: string,
  intMode: IntMode,
  customTypes: Set<string>,
): string {
  let base: string;
  if (col.typeOverride !== undefined) {
    base = col.typeOverride.trim();
    collectCustomTypeRefs(base, customTypes);
  } else if (targetKind === 'collection') {
    base = syncJsonBaseToTs(col.type);
  } else {
    base = sqlColumnBaseToTs(col.type, intMode);
  }
  return nullable(base, col.nullable);
}

/** Render `.ldp/queries.d.ts` and, when `.sql` files exist, `.ldp/queries.sql.d.ts`. */
export function generateDts(
  cfg: Pick<ResolvedTypesConfig, 'intMode' | 'typesFile' | 'outPath' | 'moduleName' | 'database'>,
  inlineDescribed: Map<string, Map<string, DescribedQuery>>,
  fileDescribed: readonly [ExtractedSqlFile, DescribedQuery][],
  namedRows: Map<string, DescribedColumn[]>,
  extras?: TypegenExtras,
  usedCustomTypes?: Set<string>,
): [string, string | undefined] {
  const customTypes = new Set<string>();
  const colTs = (c: DescribedColumn) => columnToTs(c, cfg.intMode, customTypes);

  const registryBlocks: string[] = [];
  for (const db of [...inlineDescribed.keys()].sort(byteCompare)) {
    const queries = inlineDescribed.get(db)!;
    if (queries.size === 0) continue;
    const entries: string[] = [];
    for (const rawSql of [...queries.keys()].sort(byteCompare)) {
      const desc = queries.get(rawSql)!;
      const params = paramsTuple(desc, cfg.intMode);
      const row = rowType(desc.columns, colTs);
      const scalar = scalarType(desc, colTs);
      entries.push(
        `      ${jsonStr(rawSql)}: {\n        params: ${params};\n        row: ${row};\n        scalar: ${scalar};\n        readOnly: ${desc.readOnly};\n      };`,
      );
    }
    registryBlocks.push(`    ${jsonStr(db)}: {\n${entries.join('\n')}\n    };`);
  }

  const namedEntries: string[] = [];
  for (const name of [...namedRows.keys()].sort(byteCompare)) {
    namedEntries.push(`    ${jsonStr(name)}: ${rowType(namedRows.get(name)!, colTs)};`);
  }

  const syncBlocks: string[] = [];
  if (extras?.syncs) {
    for (const db of [...extras.syncs.keys()].sort(byteCompare)) {
      const map = extras.syncs.get(db)!;
      if (map.size === 0) continue;
      const entries: string[] = [];
      for (const name of [...map.keys()].sort(byteCompare)) {
        const sync = map.get(name)!;
        const doc = rowType(sync.columns, (c) => syncColumnToTs(c, sync.targetKind, cfg.intMode, customTypes));
        entries.push(`      ${jsonStr(name)}: ${doc};`);
      }
      syncBlocks.push(`    ${jsonStr(db)}: {\n${entries.join('\n')}\n    };`);
    }
  }

  const collectionBlocks: string[] = [];
  if (extras?.collections) {
    for (const cat of [...extras.collections.keys()].sort(byteCompare)) {
      const map = extras.collections.get(cat)!;
      if (map.size === 0) continue;
      const entries: string[] = [];
      for (const name of [...map.keys()].sort(byteCompare)) {
        const col = map.get(name)!;
        entries.push(`      ${jsonStr(name)}: ${renderSearchFieldsObject(col.fields, true)};`);
      }
      collectionBlocks.push(`    ${jsonStr(cat)}: {\n${entries.join('\n')}\n    };`);
    }
  }

  let relTypes: string | undefined;
  if (cfg.typesFile !== undefined) {
    const rel = relativeFrom(dirname(cfg.outPath), cfg.typesFile);
    relTypes = rel.startsWith('.') ? rel : `./${rel}`;
  }

  const siblingName = sqlFilesDtsPath(cfg.outPath).split(/[\\/]/).pop() ?? 'queries.sql.d.ts';

  const fileCustomTypes = new Set<string>();
  let filesDts: string | undefined;
  if (fileDescribed.length) {
    // Wildcard `declare module "*/x.sql"` must live in a global script `.d.ts`
    // (no top-level import/export) to be an ambient module, not an augmentation.
    // Bun 1.5+ (`@types/bun` ts7.1/import-attributes.d.ts) defines
    // `declare module "*" with { type: "text" }`, which wins over extension
    // ambient modules for `import q from './x.sql' with { type: 'text' }`
    // unless a matching `with { type: "text" }` declaration is emitted too.
    const sorted = [...fileDescribed].sort((a, b) => byteCompare(a[0].modulePattern, b[0].modulePattern));
    const decls = sorted.map(([file, desc]) => {
      const inlineTs = (c: DescribedColumn) => columnToTsInline(c, cfg.intMode, relTypes, fileCustomTypes);
      const params = paramsTuple(desc, cfg.intMode);
      const row = rowType(desc.columns, inlineTs);
      const scalar = scalarType(desc, inlineTs);
      const typed = `import(${jsonStr(cfg.moduleName)}).TypedSql<${jsonStr(file.database)}, ${params}, ${row}, ${scalar}, ${desc.readOnly}>`;
      const pattern = jsonStr(file.modulePattern);
      return [
        `declare module ${pattern} {\n  const sql: ${typed};\n  export default sql;\n}`,
        `declare module ${pattern} with { type: "text" } {\n  const sql: ${typed};\n  export default sql;\n}`,
      ].join('\n\n');
    });
    filesDts = `// Generated by ldp-bun types. Do not edit manually.\n${decls.join('\n\n')}\n`;
  }

  const lines = ['// Generated by ldp-bun types. Do not edit manually.'];
  if (filesDts !== undefined) lines.push(`/// <reference path=${jsonStr(`./${siblingName}`)} />`);
  lines.push(`import type { LdpConfig as _LdpConfig } from ${jsonStr(cfg.moduleName)};`);
  if (relTypes !== undefined && customTypes.size) {
    lines.push(`import type { ${[...customTypes].sort(byteCompare).join(', ')} } from ${jsonStr(relTypes)};`);
  }
  lines.push('');
  lines.push(`declare module ${jsonStr(cfg.moduleName)} {`);
  lines.push('  interface LdpConfig {');
  if (cfg.database !== undefined) lines.push(`    defaultDatabase: ${jsonStr(cfg.database)};`);
  lines.push(`    defaultInt: ${jsonStr(cfg.intMode)};`);
  lines.push('  }');
  lines.push('');
  lines.push('  interface LdpQueryRegistry {');
  if (registryBlocks.length) lines.push(registryBlocks.join('\n'));
  lines.push('  }');
  if (namedEntries.length) {
    lines.push('');
    lines.push('  interface LdpNamedRowRegistry {');
    lines.push(namedEntries.join('\n'));
    lines.push('  }');
  }
  if (syncBlocks.length) {
    lines.push('');
    lines.push('  interface LdpSyncRegistry {');
    lines.push(syncBlocks.join('\n'));
    lines.push('  }');
  }
  if (collectionBlocks.length) {
    lines.push('');
    lines.push('  interface LdpCollectionRegistry {');
    lines.push(collectionBlocks.join('\n'));
    lines.push('  }');
  }
  lines.push('}');
  lines.push('');
  if (usedCustomTypes) {
    for (const t of customTypes) usedCustomTypes.add(t);
    for (const t of fileCustomTypes) usedCustomTypes.add(t);
  }
  return [lines.join('\n'), filesDts];
}

/** Rows named by `-- @type: Name` directives; the same name must keep one shape. */
export function collectNamedRows(
  cfg: Pick<ResolvedTypesConfig, 'intMode'>,
  inline: readonly ExtractedInlineQuery[],
  fileDescribed: readonly [ExtractedSqlFile, DescribedQuery][],
  described: Map<string, DescribedQuery>,
): { named: Map<string, DescribedColumn[]>; diagnostics: Diagnostic[] } {
  const named = new Map<string, DescribedColumn[]>();
  const seen = new Map<string, { file: string; line: number; row: string }>();
  const diagnostics: Diagnostic[] = [];
  const scratch = new Set<string>();

  const register = (name: string, file: string, line: number, desc: DescribedQuery) => {
    if (!isValidTsIdent(name)) {
      diagnostics.push({
        file,
        line,
        col: 1,
        message: `invalid \`@type\` name '${name}': must be a valid TypeScript identifier`,
      });
      return;
    }
    const row = rowType(desc.columns, (c) => columnToTs(c, cfg.intMode, scratch));
    const prev = seen.get(name);
    if (prev) {
      if (prev.row !== row) {
        diagnostics.push({
          file,
          line,
          col: 1,
          message: `conflicting \`@type: ${name}\` row shape (previously declared at ${prev.file}:${prev.line})`,
        });
      }
      return;
    }
    seen.set(name, { file, line, row });
    named.set(name, desc.columns);
  };

  for (const q of inline) {
    const name = parseSqlDirective(q.rawSql, 'type');
    if (name === undefined) continue;
    const desc =
      described.get(entryKey(q.database, sha256Hex(normalizeSql(q.rawSql)))) ??
      described.get(entryKey(q.database, sha256Hex(q.rawSql)));
    if (desc) register(name, q.file, q.line, desc);
  }
  for (const [f, desc] of fileDescribed) {
    const name = parseSqlDirective(f.rawSql, 'type');
    if (name !== undefined) register(name, f.file, 1, desc);
  }
  return { named, diagnostics };
}

const entryKey = (database: string, hash: string) => `${database}\0${hash}`;

/** Byte-order key sort, recursively (matches the Rust `BTreeMap` cache layout). */
function sortedRecord<T>(m: Map<string, T>): Record<string, T> {
  const out: Record<string, T> = {};
  for (const k of [...m.keys()].sort(byteCompare)) out[k] = m.get(k)!;
  return out;
}

function normalizeFieldSpecs(fields: readonly FieldSpec[]): FieldSpec[] {
  return fields.map((f) => {
    const out: FieldSpec = { name: f.name, type: f.type };
    if (f.required) out.required = true;
    if (f.facet) out.facet = true;
    if (f.sort) out.sort = true;
    if (f.caseInsensitive) out.caseInsensitive = true;
    if (f.reference !== undefined) out.reference = f.reference;
    if (f.locale !== undefined) out.locale = f.locale;
    if (f.collation !== undefined) out.collation = f.collation;
    if (f.stem) out.stem = true;
    if (f.foldAccents) out.foldAccents = true;
    if (f.fields && f.fields.length > 0) out.fields = normalizeFieldSpecs(f.fields);
    return out;
  });
}

/** Run type generation once (no printing). Throws on configuration or I/O errors. */
export async function runTypegen(
  cfg: ResolvedTypesConfig,
  externalDescriber?: Describer,
): Promise<TypesResult> {
  const { inline, sqlFiles, diagnostics } = discoverQueries({
    baseDir: cfg.baseDir,
    include: cfg.include,
    database: cfg.database,
    moduleName: cfg.moduleName,
  });
  const warnings: string[] = [];
  const fail = (queryCount: number, diags: Diagnostic[]): TypesResult => ({
    queryCount,
    fileCount: sqlFiles.length,
    dtsChanged: false,
    cacheChanged: false,
    diagnostics: diags,
    ...(warnings.length > 0 ? { warnings } : {}),
  });
  if (diagnostics.length) return fail(0, diagnostics);

  interface Unique {
    database: string;
    rawSql: string;
    hash: string;
    rawHashes: Set<string>;
    sites: { file: string; line: number; col: number }[];
  }
  const unique = new Map<string, Unique>();
  const add = (database: string, rawSql: string, site: { file: string; line: number; col: number }) => {
    const hash = sha256Hex(normalizeSql(rawSql));
    const rawHash = sha256Hex(rawSql);
    const key = entryKey(database, hash);
    const e = unique.get(key);
    if (e) {
      e.rawHashes.add(rawHash);
      e.sites.push(site);
    } else {
      unique.set(key, { database, rawSql, hash, rawHashes: new Set([rawHash]), sites: [site] });
    }
  };
  for (const q of inline) add(q.database, q.rawSql, { file: q.file, line: q.line, col: q.col });
  for (const f of sqlFiles) add(f.database, f.rawSql, { file: f.file, line: 1, col: 1 });
  const uniqueKeys = [...unique.keys()].sort(byteCompare);

  const syncDbs = new Set<string>();
  for (const e of unique.values()) {
    if (e.database) syncDbs.add(e.database);
  }
  for (const t of cfg.migrationTargets) {
    if (t.db) syncDbs.add(t.db);
  }
  if (cfg.database) syncDbs.add(cfg.database);

  const described = new Map<string, DescribedQuery>();
  const syncsByDb = new Map<string, Map<string, CachedSync>>();
  const collectionsByCatalog = new Map<string, Map<string, CachedCollection>>();

  if (cfg.offline) {
    if (uniqueKeys.length > 0 || existsSync(cfg.cachePath)) {
      const cache = loadOfflineCache(cfg.cachePath);
      for (const key of uniqueKeys) {
        const e = unique.get(key)!;
        const dbCache = cache.queries[e.database];
        let hit = dbCache?.[e.hash];
        if (!hit && dbCache) {
          for (const rh of e.rawHashes) {
            if (dbCache[rh]) {
              hit = dbCache[rh];
              break;
            }
          }
        }
        if (hit) {
          described.set(key, normalizeDescribed(hit));
        } else {
          for (const s of e.sites) {
            diagnostics.push({
              ...s,
              message: `query not found in offline cache '${cfg.cachePath}' (hash ${e.hash}); run \`ldp-bun types --prepare\` against a live server`,
            });
          }
        }
      }
      if (cache.syncs) {
        for (const [db, entries] of Object.entries(cache.syncs)) {
          const m = new Map<string, CachedSync>();
          for (const [name, s] of Object.entries(entries)) m.set(name, s);
          if (m.size > 0) syncsByDb.set(db, m);
        }
      }
      if (cache.collections) {
        for (const [cat, entries] of Object.entries(cache.collections)) {
          const m = new Map<string, CachedCollection>();
          for (const [name, c] of Object.entries(entries)) m.set(name, c);
          if (m.size > 0) collectionsByCatalog.set(cat, m);
        }
      }
    }
  } else {
    const shouldOpen =
      uniqueKeys.length > 0 ||
      externalDescriber !== undefined ||
      (cfg.sim && cfg.migrationTargets.length > 0) ||
      (cfg.namespace !== undefined && cfg.token !== undefined);
    if (shouldOpen) {
      let describer: Describer;
      let cleanup: (() => Promise<void>) | undefined;
      if (externalDescriber) {
        describer = externalDescriber;
      } else if (cfg.sim) {
        const extraDbs = [...new Set([...syncDbs])];
        const session = await openSimTypegenSession(cfg, extraDbs);
        describer = session.describer;
        cleanup = session.close;
      } else {
        const namespace = cfg.namespace;
        if (namespace === undefined) {
          throw new Error(
            'ldp-bun types requires `namespace` (in ldp.toml, LDP_NAMESPACE, or --namespace), or pass --sim / --offline',
          );
        }
        const token = cfg.token;
        if (token === undefined) {
          throw new Error(
            'ldp-bun types requires `token` (in ldp.toml, LDP_TOKEN, LDP_BOOTSTRAP_TOKEN, or --token), or pass --sim / --offline',
          );
        }
        describer = await openDescriber(cfg, namespace, token);
        cleanup = () => describer.close();
      }
      const results = new Map<string, DescribedQuery | Error>();
      try {
        if (uniqueKeys.length > 0) {
          // At most 16 describes in flight.
          let next = 0;
          const worker = async () => {
            while (next < uniqueKeys.length) {
              const key = uniqueKeys[next++]!;
              const e = unique.get(key)!;
              try {
                results.set(key, await describer.describe(e.database, e.rawSql));
              } catch (err) {
                results.set(key, err instanceof Error ? err : new Error(String(err)));
              }
            }
          };
          await Promise.all(Array.from({ length: Math.min(16, uniqueKeys.length) }, worker));
        }

        if (describer.listSyncs) {
          for (const db of [...syncDbs].sort(byteCompare)) {
            const syncsStatus = await describer.listSyncs(db);
            if (!syncsStatus || syncsStatus.syncs.length === 0) continue;
            const dbMap = new Map<string, CachedSync>();
            for (const s of syncsStatus.syncs) {
              const entry: CachedSync = {
                name: s.name,
                targetKind: s.targetKind,
                target: s.target,
                columns: s.columns.map((c) => {
                  const col: DescribedColumn = { name: c.name, type: c.type, nullable: c.nullable };
                  if (c.typeOverride !== undefined && c.typeOverride !== null) col.typeOverride = c.typeOverride;
                  return col;
                }),
              };
              if (s.catalog !== undefined) entry.catalog = s.catalog;
              if (s.collection !== undefined) entry.collection = s.collection;
              dbMap.set(s.name, entry);

              const targetExists = s.targetStatus?.exists === true;
              for (const d of s.diagnostics) {
                const msg = `sync '${db}.${s.name}' -> ${s.target}: [${d.code}] ${d.message}`;
                if (targetExists && d.level === 'error') {
                  diagnostics.push({
                    file: cfg.tomlPath ?? cfg.outPath,
                    line: 1,
                    col: 1,
                    message: msg,
                  });
                } else {
                  warnings.push(msg);
                }
              }
            }
            if (dbMap.size > 0) syncsByDb.set(db, dbMap);
          }
        }

        if (describer.listCatalogs && describer.listCollections) {
          const catalogs = await describer.listCatalogs();
          for (const cat of [...catalogs].sort(byteCompare)) {
            const cols = await describer.listCollections(cat);
            if (cols.length === 0) continue;
            const catMap = new Map<string, CachedCollection>();
            for (const c of cols) {
              catMap.set(c.name, { name: c.name, fields: normalizeFieldSpecs(c.fields ?? []) });
            }
            collectionsByCatalog.set(cat, catMap);
          }
        }
      } finally {
        if (cleanup) await cleanup();
      }
      for (const key of uniqueKeys) {
        const r = results.get(key)!;
        if (r instanceof Error) for (const s of unique.get(key)!.sites) diagnostics.push({ ...s, message: r.message });
        else described.set(key, r);
      }
    }
  }
  if (diagnostics.length) return fail(unique.size, diagnostics);

  const inlineDescribed = new Map<string, Map<string, DescribedQuery>>();
  for (const q of inline) {
    let m = inlineDescribed.get(q.database);
    if (!m) inlineDescribed.set(q.database, (m = new Map()));
    const norm = normalizeSql(q.rawSql);
    m.set(norm, described.get(entryKey(q.database, sha256Hex(norm)))!);
  }
  const fileDescribed = sqlFiles.map(
    (f) => [f, described.get(entryKey(f.database, sha256Hex(normalizeSql(f.rawSql))))!] as [ExtractedSqlFile, DescribedQuery],
  );

  const named = collectNamedRows(cfg, inline, fileDescribed, described);
  if (named.diagnostics.length) return fail(unique.size, named.diagnostics);

  const extras: TypegenExtras | undefined =
    syncsByDb.size > 0 || collectionsByCatalog.size > 0
      ? { syncs: syncsByDb, collections: collectionsByCatalog }
      : undefined;
  const usedCustomTypes = new Set<string>();
  const [dts, filesDts] = generateDts(cfg, inlineDescribed, fileDescribed, named.named, extras, usedCustomTypes);
  if (cfg.typesFile === undefined && usedCustomTypes.size > 0) {
    const list = [...usedCustomTypes].sort(byteCompare).join(', ');
    warnings.push(
      `custom type override(s) (${list}) used without [bun].types in ldp.toml (or --types); .ldp/queries.d.ts will not import them`,
    );
  }
  let dtsChanged = writeIfChanged(cfg.outPath, dts, cfg.check);
  const filesOut = sqlFilesDtsPath(cfg.outPath);
  if (filesDts !== undefined) {
    if (writeIfChanged(filesOut, filesDts, cfg.check)) dtsChanged = true;
  } else if (existsSync(filesOut)) {
    if (!cfg.check) rmSync(filesOut, { force: true });
    dtsChanged = true;
  }

  let cacheChanged = false;
  if (cfg.prepare && !cfg.offline) {
    const byDb = new Map<string, Map<string, DescribedQuery>>();
    for (const key of uniqueKeys) {
      const e = unique.get(key)!;
      let m = byDb.get(e.database);
      if (!m) byDb.set(e.database, (m = new Map()));
      m.set(e.hash, described.get(key)!);
    }
    const queries: Record<string, Record<string, DescribedQuery>> = {};
    for (const db of [...byDb.keys()].sort(byteCompare)) queries[db] = sortedRecord(byDb.get(db)!);
    const file: QueryCacheFile =
      cfg.database !== undefined ? { version: 1, defaultDatabase: cfg.database, queries } : { version: 1, queries };
    if (syncsByDb.size > 0) {
      const syncs: Record<string, Record<string, CachedSync>> = {};
      for (const db of [...syncsByDb.keys()].sort(byteCompare)) syncs[db] = sortedRecord(syncsByDb.get(db)!);
      file.syncs = syncs;
    }
    if (collectionsByCatalog.size > 0) {
      const collections: Record<string, Record<string, CachedCollection>> = {};
      for (const cat of [...collectionsByCatalog.keys()].sort(byteCompare)) {
        collections[cat] = sortedRecord(collectionsByCatalog.get(cat)!);
      }
      file.collections = collections;
    }
    cacheChanged = writeIfChanged(cfg.cachePath, `${JSON.stringify(file, null, 2)}\n`, cfg.check);
  }

  return {
    queryCount: unique.size,
    fileCount: sqlFiles.length,
    dtsChanged,
    cacheChanged,
    diagnostics: [],
    ...(warnings.length > 0 ? { warnings } : {}),
  };
}

interface SimTypegenSession {
  sim: SimHarness;
  describer: Describer;
  rebootstrap(cfg: ResolvedTypesConfig, extraDbs?: string[]): Promise<void>;
  close(): Promise<void>;
}

async function bootstrapSimForTypegen(
  target: SimHarness,
  cfg: ResolvedTypesConfig,
  extraDbs: string[],
): Promise<void> {
  const dbs = new Set<string>();
  for (const t of cfg.migrationTargets) dbs.add(t.db);
  if (cfg.database) dbs.add(cfg.database);
  for (const db of extraDbs) {
    if (db) dbs.add(db);
  }
  const migrations = cfg.migrationTargets.map((t) => ({
    database: t.db,
    scope: t.scope,
    dir: t.dir,
  }));
  if (dbs.size > 0 || migrations.length > 0) {
    await target.bootstrap({
      namespace: target.defaultNamespace,
      database: cfg.database,
      provision: dbs.size > 0 ? { databases: [...dbs].sort(byteCompare) } : undefined,
      setup: migrations.length > 0 ? { migrations } : undefined,
      remember: false,
    });
  }
}

async function openSimTypegenSession(
  cfg: ResolvedTypesConfig,
  extraDbs: string[],
): Promise<SimTypegenSession> {
  const attached = !!process.env.LDP_SIM_URL?.trim();
  const sim = await useSim({
    namespace: cfg.namespace ?? 'sim',
    database: cfg.database,
    bin: cfg.simBin,
    image: cfg.simImage,
  });

  let active: SimHarness = sim;
  let describer: Describer | undefined;
  try {
    // When attaching to a shared LDP_SIM_URL simulator, work in an isolated
    // namespace so we never clash with or wipe other tests/dev state.
    if (attached) {
      active = await sim.isolatedNamespace('typegen', { database: cfg.database });
    }
    await bootstrapSimForTypegen(active, cfg, extraDbs);
    const makeDescriber = (target: SimHarness) =>
      openDescriber(
        { ...cfg, seeds: [target.connectionString], seedsSet: true, url: target.httpUrl, urlForced: false },
        target.defaultNamespace,
        target.token,
      );
    describer = await makeDescriber(active);

    const session: SimTypegenSession = {
      sim,
      describer,
      async rebootstrap(nextCfg: ResolvedTypesConfig, nextExtraDbs: string[] = []) {
        await session.describer.close();
        if (attached) {
          active = await sim.isolatedNamespace('typegen', { database: nextCfg.database });
        } else {
          await sim.reset({ rebootstrap: false });
          active = sim;
        }
        await bootstrapSimForTypegen(active, nextCfg, nextExtraDbs);
        session.describer = await makeDescriber(active);
      },
      async close() {
        await session.describer.close();
        await sim.close();
      },
    };
    return session;
  } catch (err) {
    if (describer) await describer.close();
    await sim.close();
    throw err;
  }
}

function displayRel(base: string, path: string): string {
  const rel = relativeFrom(base, path);
  return rel === '' ? path : rel;
}

/**
 * Generate types once, printing diagnostics and a summary like the CLI.
 * Resolves `true` when everything verified (and, with `check`, was up to date).
 */
export async function generateTypes(opts: TypesOptions = {}): Promise<boolean> {
  const cfg = resolveTypesConfig(opts);
  return await execOnce(cfg);
}

async function execOnce(cfg: ResolvedTypesConfig, externalDescriber?: Describer): Promise<boolean> {
  const t0 = performance.now();
  const res = await runTypegen(cfg, externalDescriber);
  if (res.warnings?.length) {
    for (const w of res.warnings) console.warn(`warning: ${w}`);
  }
  if (res.diagnostics.length) {
    for (const d of res.diagnostics) console.error(`${displayRel(cfg.baseDir, d.file)}:${d.line}:${d.col}: ${d.message}`);
    console.error(`ldp-bun types: ${res.diagnostics.length} verification error(s)`);
    return false;
  }
  if (cfg.check && (res.dtsChanged || res.cacheChanged)) {
    const stale: string[] = [];
    if (res.dtsChanged) stale.push(displayRel(cfg.baseDir, cfg.outPath));
    if (res.cacheChanged) stale.push(displayRel(cfg.baseDir, cfg.cachePath));
    console.error(
      `ldp-bun types --check: out of date (${stale.join(', ')}); run \`ldp-bun types${cfg.sim ? ' --sim' : ''}${cfg.prepare ? ' --prepare' : ''}\``,
    );
    return false;
  }
  const ms = Math.round(performance.now() - t0);
  const mode = cfg.offline ? 'offline' : cfg.sim ? 'sim' : 'live';
  console.log(
    `ldp-bun types (${mode}): verified ${res.queryCount} unique query(s) (${res.fileCount} .sql file(s)) in ${ms}ms -> ${displayRel(cfg.baseDir, cfg.outPath)}`,
  );
  return true;
}

export function listMigrationFiles(targets: MigrateTarget[]): string[] {
  const out: string[] = [];
  const walk = (dir: string, visited: Set<string>) => {
    let canon: string;
    let entries;
    try {
      canon = realpathSync(dir);
      if (visited.has(canon)) return;
      visited.add(canon);
      entries = readdirSync(dir, { withFileTypes: true });
    } catch {
      // directory unreadable, vanished, or broken symlink
      return;
    }
    for (const entry of entries) {
      const name = entry.name;
      if (name.startsWith('.')) continue;
      const full = join(dir, name);
      let isDir = entry.isDirectory();
      if (!isDir && entry.isSymbolicLink()) {
        try {
          isDir = statSync(full).isDirectory();
        } catch {
          continue;
        }
      }
      if (isDir) {
        walk(full, visited);
      } else if (name.endsWith('.sql')) {
        out.push(full);
      }
    }
  };
  for (const t of targets) {
    if (!existsSync(t.dir)) continue;
    walk(t.dir, new Set());
  }
  return out;
}

function snapshotFiles(files: string[]): string {
  const parts: string[] = [];
  for (const f of files.sort(byteCompare)) {
    try {
      const s = statSync(f);
      parts.push(`${f}\0${s.size}\0${s.mtimeMs}`);
    } catch {
      // vanished between listing and stat
    }
  }
  return parts.join('\n');
}

function snapshot(cfg: ResolvedTypesConfig): string {
  const files = listWatchedFiles(cfg.baseDir, cfg.include);
  if (cfg.tomlPath) files.push(cfg.tomlPath);
  return snapshotFiles(files);
}

function migrationSnapshot(cfg: ResolvedTypesConfig): string {
  const files = listMigrationFiles(cfg.migrationTargets);
  if (cfg.tomlPath) files.push(cfg.tomlPath);
  return snapshotFiles(files);
}

/**
 * Regenerate on every change to a query file or `ldp.toml` until `signal` aborts.
 * Against a live server, migrations are never run automatically; with `--sim`,
 * changes to migration files reset and re-apply migrations in the in-memory simulator.
 */
export async function watchTypes(opts: TypesOptions = {}, signal?: AbortSignal): Promise<void> {
  let cfg = resolveTypesConfig(opts);
  let simSession: SimTypegenSession | undefined;
  if (cfg.sim && !cfg.offline) {
    const discovered = discoverQueries({
      baseDir: cfg.baseDir,
      include: cfg.include,
      database: cfg.database,
      moduleName: cfg.moduleName,
    });
    const extraDbs = [
      ...new Set([
        ...discovered.inline.map((q) => q.database),
        ...discovered.sqlFiles.map((f) => f.database),
      ].filter(Boolean)),
    ];
    simSession = await openSimTypegenSession(cfg, extraDbs);
  }
  const run = async () => {
    try {
      await execOnce(cfg, simSession?.describer);
    } catch (e) {
      console.error(`ldp-bun types: ${(e as Error)?.message ?? e}`);
    }
  };
  try {
    await run();
    console.log(
      simSession
        ? 'ldp-bun types (--sim): watching query and migration files for changes...'
        : 'ldp-bun types: watching query files for changes (migrations are never run automatically)...',
    );
    let prev = snapshot(cfg);
    let prevMig = simSession ? migrationSnapshot(cfg) : '';
    while (!signal?.aborted) {
      await Bun.sleep(250);
      const cur = snapshot(cfg);
      const curMig = simSession ? migrationSnapshot(cfg) : '';
      if (cur === prev && curMig === prevMig) continue;
      // Let editors finish atomic saves.
      await Bun.sleep(100);
      prev = snapshot(cfg);
      const nextMig = simSession ? migrationSnapshot(cfg) : '';
      const migrationsChanged = simSession !== undefined && nextMig !== prevMig;
      prevMig = nextMig;
      try {
        cfg = resolveTypesConfig(opts);
        if (simSession && migrationsChanged) {
          const discovered = discoverQueries({
            baseDir: cfg.baseDir,
            include: cfg.include,
            database: cfg.database,
            moduleName: cfg.moduleName,
          });
          const extraDbs = [
            ...new Set([
              ...discovered.inline.map((q) => q.database),
              ...discovered.sqlFiles.map((f) => f.database),
            ].filter(Boolean)),
          ];
          await simSession.rebootstrap(cfg, extraDbs);
        }
      } catch (e) {
        console.error(`ldp-bun types: ${(e as Error)?.message ?? e}`);
        continue;
      }
      await run();
    }
  } finally {
    if (simSession) await simSession.close();
  }
}
