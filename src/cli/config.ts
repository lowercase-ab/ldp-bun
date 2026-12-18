// Project configuration for the `ldp-bun` CLI (`ldp-bun types`, `ldp-bun migrate`):
// `ldp.toml` (found walking up from the working directory) + `LDP_*`
// environment variables + `.env` / `.env.local` next to `ldp.toml` and in the
// working directory. Real environment variables win over `.env` files, which
// win over `ldp.toml`.

import { existsSync, readFileSync, statSync } from 'node:fs';
import { dirname, isAbsolute, join, resolve } from 'node:path';

export interface MigrationScopeConfig {
  database?: string;
  scope?: string;
  dir?: string;
}

export interface BunSectionConfig {
  int?: string;
  include?: string[];
  out?: string;
  module?: string;
  types?: string;
}

export interface DevConfig {
  /** Directory holding `ldp.toml` (or the working directory without one). */
  baseDir: string;
  tomlPath?: string;
  /**
   * Data HTTP URL (`LDP_URL`, `url` in ldp.toml), only when set. No longer
   * needed: `types` and `skill export` reach the node over the client
   * protocol with `seeds`, and use this only for nodes too old for that.
   */
  url?: string;
  /** Binary client seeds (`host:7423?pin=…`). */
  seeds: string[];
  /** Whether `seeds` came from `LDP_SEEDS` or ldp.toml (not a default). */
  seedsSet: boolean;
  namespace?: string;
  token?: string;
  database?: string;
  scope?: string;
  migrations?: string;
  cachePath: string;
  offline: boolean;
  bun: BunSectionConfig;
  /** `[migrations.<name>]` sections, sorted by name. */
  migrationScopes: Map<string, MigrationScopeConfig>;
}

export function resolvePath(base: string, raw: string): string {
  return isAbsolute(raw) ? raw : join(base, raw);
}

function nonEmpty(v: unknown): string | undefined {
  if (v === undefined || v === null) return undefined;
  const s = String(v).trim();
  return s === '' ? undefined : s;
}

function truthy(v: string | undefined): boolean | undefined {
  if (v === undefined) return undefined;
  switch (v.toLowerCase()) {
    case '1':
    case 'true':
    case 'yes':
    case 'on':
      return true;
    case '0':
    case 'false':
    case 'no':
    case 'off':
      return false;
    default:
      return undefined;
  }
}

/** Trimmed, non-empty process environment variable. */
export function envOpt(name: string): string | undefined {
  return nonEmpty(process.env[name]);
}

export function envTruthy(name: string): boolean | undefined {
  return truthy(envOpt(name));
}

function stringList(v: unknown): string[] {
  if (Array.isArray(v)) return v.map((x) => String(x).trim()).filter((x) => x !== '');
  if (typeof v === 'string') return v.split(',').map((x) => x.trim()).filter((x) => x !== '');
  return [];
}

function findLdpToml(start: string, explicit?: string): string | undefined {
  if (explicit) return resolvePath(start, explicit);
  const fromEnv = envOpt('LDP_CONFIG');
  if (fromEnv) return resolvePath(start, fromEnv);
  let cur = resolve(start);
  for (;;) {
    const candidate = join(cur, 'ldp.toml');
    if (existsSync(candidate) && statSync(candidate).isFile()) return candidate;
    const parent = dirname(cur);
    if (parent === cur) return undefined;
    cur = parent;
  }
}

/** Parse a `.env` file body into `out` (later files override earlier ones). */
export function parseDotenvInto(text: string, out: Map<string, string>): void {
  for (const rawLine of text.split(/\r?\n/)) {
    let line = rawLine.trim();
    if (line === '' || line.startsWith('#')) continue;
    if (line.startsWith('export ')) line = line.slice(7).trimStart();
    const eq = line.indexOf('=');
    if (eq < 0) continue;
    const key = line.slice(0, eq).trim();
    if (key === '') continue;
    const val = line.slice(eq + 1).trim();
    let unquoted: string;
    if (val.length >= 2 && val.startsWith('"') && val.endsWith('"')) {
      unquoted = val
        .slice(1, -1)
        .replaceAll('\\n', '\n')
        .replaceAll('\\r', '\r')
        .replaceAll('\\t', '\t')
        .replaceAll('\\"', '"')
        .replaceAll('\\\\', '\\');
    } else if (val.length >= 2 && val.startsWith("'") && val.endsWith("'")) {
      unquoted = val.slice(1, -1);
    } else {
      unquoted = val.split(' #')[0]!.trim();
    }
    if (unquoted !== '') out.set(key, unquoted);
  }
}

function loadDotenvFiles(baseDir: string, cwd: string): Map<string, string> {
  const out = new Map<string, string>();
  const dirs = resolve(cwd) === resolve(baseDir) ? [baseDir] : [baseDir, cwd];
  for (const dir of dirs) {
    for (const name of ['.env', '.env.local']) {
      const p = join(dir, name);
      if (existsSync(p)) parseDotenvInto(readFileSync(p, 'utf8'), out);
    }
  }
  return out;
}

/** `0.0.0.0:7422` → `127.0.0.1:7422`, `[::]:7422` → `[::1]:7422`. */
export function normalizeLocalListen(addr: string): string {
  const t = addr.trim();
  if (t.startsWith('0.0.0.0:')) return `127.0.0.1:${t.slice(8)}`;
  if (t.startsWith('[::]:')) return `[::1]:${t.slice(5)}`;
  return t;
}

function hostOf(authority: string): string {
  if (authority.startsWith('[')) {
    const end = authority.indexOf(']');
    return end >= 0 ? authority.slice(0, end + 1) : '[::1]';
  }
  const colon = authority.lastIndexOf(':');
  return colon >= 0 ? authority.slice(0, colon) : authority;
}

function stripScheme(s: string, schemes: string[]): string {
  for (const scheme of schemes) if (s.startsWith(scheme)) return s.slice(scheme.length);
  return s;
}

/** Binary seed (`host:7423`) for a data HTTP URL. */
export function deriveSeedFromUrl(url: string): string {
  const rest = stripScheme(url.trim(), ['http://', 'https://']);
  const host = hostOf(rest.split('/')[0] ?? '') || '127.0.0.1';
  return `${host}:7423`;
}

function detectBunModuleIn(baseDir: string): string {
  try {
    const pkg = JSON.parse(readFileSync(join(baseDir, 'package.json'), 'utf8'));
    const has = (k: string) => pkg?.dependencies?.[k] !== undefined || pkg?.devDependencies?.[k] !== undefined;
    if (has('ldp') && !has('ldp-bun')) return 'ldp';
  } catch {
    // no or unreadable package.json
  }
  return 'ldp-bun';
}

/** The module specifier `ldp-bun types` augments: `[bun].module`, else `ldp` or `ldp-bun` from package.json. */
export function detectBunModule(cfg: DevConfig): string {
  return cfg.bun.module ?? detectBunModuleIn(cfg.baseDir);
}

interface ParsedToml {
  url?: string;
  seeds: string[];
  namespace?: string;
  token?: string;
  database?: string;
  scope?: string;
  migrations?: string;
  cachePath?: string;
  offline: boolean;
  bun: BunSectionConfig;
  migrationScopes: Map<string, MigrationScopeConfig>;
}

function parseLdpToml(text: string, path: string, baseDir: string): ParsedToml {
  let doc: Record<string, unknown>;
  try {
    doc = Bun.TOML.parse(text) as Record<string, unknown>;
  } catch (e) {
    throw new Error(`invalid '${path}': ${(e as Error)?.message ?? e}`);
  }
  const str = (v: unknown) => (typeof v === 'string' || typeof v === 'number' ? nonEmpty(v) : undefined);
  const pathOf = (v: unknown) => {
    const s = str(v);
    return s === undefined ? undefined : resolvePath(baseDir, s);
  };

  const out: ParsedToml = {
    url: str(doc.url),
    seeds: stringList(doc.server ?? doc.seeds),
    namespace: str(doc.namespace),
    token: str(doc.token),
    database: str(doc.database),
    scope: str(doc.scope),
    migrations: pathOf(doc.migrations),
    cachePath: pathOf(doc.cache),
    offline: doc.offline === true || ['true', '1'].includes(String(doc.offline ?? '').toLowerCase()),
    bun: {},
    migrationScopes: new Map(),
  };

  const bun = doc.bun;
  if (bun && typeof bun === 'object') {
    const b = bun as Record<string, unknown>;
    out.bun.int = str(b.int);
    const include = stringList(b.include);
    if (include.length) out.bun.include = include;
    out.bun.out = pathOf(b.out);
    out.bun.module = str(b.module);
    out.bun.types = pathOf(b.types);
  }

  const migrations = doc.migrations;
  if (migrations && typeof migrations === 'object' && !Array.isArray(migrations)) {
    for (const name of Object.keys(migrations).sort(byteCompare)) {
      const s = (migrations as Record<string, unknown>)[name];
      if (!s || typeof s !== 'object') continue;
      const section = s as Record<string, unknown>;
      out.migrationScopes.set(name, {
        database: str(section.database ?? section.db),
        scope: str(section.scope),
        dir: pathOf(section.dir ?? section.migrations),
      });
    }
  }
  return out;
}

/** Order strings by UTF-8 bytes (matches Rust `BTreeMap<String, _>` ordering). */
export function byteCompare(a: string, b: string): number {
  if (a === b) return 0;
  return Buffer.compare(Buffer.from(a), Buffer.from(b));
}

/** Load `ldp.toml` + `.env` + `LDP_*` for a working directory. */
export function loadDevConfig(cwd: string, explicitConfig?: string): DevConfig {
  const tomlPath = findLdpToml(cwd, explicitConfig);
  const baseDir = tomlPath ? dirname(tomlPath) : cwd;
  let parsed: ParsedToml = { seeds: [], offline: false, bun: {}, migrationScopes: new Map() };
  if (tomlPath) {
    let text: string;
    try {
      text = readFileSync(tomlPath, 'utf8');
    } catch (e) {
      throw new Error(`cannot read '${tomlPath}': ${(e as Error)?.message ?? e}`);
    }
    parsed = parseLdpToml(text, tomlPath, baseDir);
  }

  const dotenv = loadDotenvFiles(baseDir, cwd);
  const env = (name: string) => envOpt(name) ?? dotenv.get(name);

  const explicitUrl = env('LDP_URL') ?? parsed.url;
  const ldpSeeds = env('LDP_SEEDS');
  const explicitSeeds = ldpSeeds !== undefined ? stringList(ldpSeeds) : parsed.seeds;

  const clientListen = env('LDP_CLIENT_LISTEN');
  const seeds = explicitSeeds.length
    ? explicitSeeds
    : explicitUrl
      ? [deriveSeedFromUrl(explicitUrl)]
      : clientListen
        ? [normalizeLocalListen(clientListen)]
        : ['127.0.0.1:7423'];

  const queryCache = env('LDP_QUERY_CACHE');
  const migrationsEnv = env('LDP_MIGRATIONS');
  const bun = { ...parsed.bun };
  const bunInt = env('LDP_BUN_INT');
  if (bunInt) bun.int = bunInt;

  return {
    baseDir,
    tomlPath,
    url: explicitUrl,
    seeds,
    seedsSet: explicitSeeds.length > 0,
    namespace: env('LDP_NAMESPACE') ?? parsed.namespace,
    token: env('LDP_TOKEN') ?? parsed.token ?? env('LDP_BOOTSTRAP_TOKEN'),
    database: env('LDP_DATABASE') ?? parsed.database,
    scope: env('LDP_MIGRATION_SCOPE') ?? parsed.scope,
    migrations: migrationsEnv ? resolvePath(cwd, migrationsEnv) : parsed.migrations,
    cachePath: queryCache
      ? resolvePath(cwd, queryCache)
      : (parsed.cachePath ?? join(baseDir, '.ldp', 'queries.json')),
    offline: truthy(env('LDP_OFFLINE')) ?? parsed.offline,
    bun,
    migrationScopes: parsed.migrationScopes,
  };
}
