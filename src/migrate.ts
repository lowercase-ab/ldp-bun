// Opt-in SQL database migration framework for the Tier-1 Bun client.
//
// Uses ldp's built-in distributed locks (`migrations/<database>`) and a
// `_migrations` table in the target database, partitioned by `scope`
// (`primary key (scope, id)`). Supports paired `.up.sql` / `.down.sql` files:
//
// - Scopes: independent migration streams sharing one database (for example
//   `'service'` and `'management'`) pass `scope: '<name>'` and maintain
//   isolated histories while serializing DDL on `migrations/<database>`.
//   Omitting `scope` uses `DEFAULT_MIGRATION_SCOPE` (`'default'`).
// - Ordering: arbitrary-size leading integers (`BigInt`, forbidding duplicate
//   integers such as `0001_a` and `1_b`), followed by non-numeric IDs in
//   alphanumeric order.
// - Write-only history: strict raw-file SHA-256 checksums matching the Rust
//   `ldp-client` crate bit-for-bit (also behind the `ldp-bun migrate` CLI).
// - Paired up/down: every migration must provide both `.up.sql` and `.down.sql`;
//   rollbacks marked `-- @destructive` refuse by default
//   (`allowDestructiveDown: false`) and warn before executing when enabled.

import { readdir, realpath, stat } from 'node:fs/promises';
import { dirname, join, relative, resolve } from 'node:path';
import type { Client } from './client.ts';
import { nowMs } from './env.ts';
import { MigrationError, SqlError } from './errors.ts';
import type { SqlAnswer } from './types.ts';

/** Default migration scope when `scope` is omitted. */
export const DEFAULT_MIGRATION_SCOPE = 'default';

const CREATE_TABLE_SQL =
  'create table if not exists _migrations (' +
  "scope text not null default 'default', " +
  'id text not null, ' +
  'name text not null, ' +
  'checksum text not null, ' +
  'applied_at timestamptz not null default now(), ' +
  'duration_ms int not null, ' +
  'primary key (scope, id)' +
  ')';

const DEFAULT_LOCK_WAIT_MS = 30_000;
const DEFAULT_LOCK_LEASE_MS = 15_000;
const DEFAULT_LOCK_OWNER = 'ldp-migrate';

// --- Pure sorting, hashing, and SQL directive helpers ------------------------

export interface SqlDirectives {
  transactional: boolean;
  destructive: boolean;
  destructiveReason?: string;
}

/**
 * Parse leading `-- @transactional: true|false` and `-- @destructive[: reason]`
 * directives before the first SQL statement in a `.up.sql` or `.down.sql` file.
 */
export function parseSqlDirectives(sql: string, isDown: boolean, label?: string): SqlDirectives {
  let transactional = true;
  let destructiveFlag = false;
  let destructiveReason: string | undefined;
  const prefix = label ? `${label}:` : 'line ';

  const lines = sql.split(/\r?\n/);
  for (let i = 0; i < lines.length; i++) {
    const trimmed = lines[i]!.trim();
    if (trimmed.length === 0) continue;
    if (!trimmed.startsWith('--')) break;
    const body = trimmed.slice(2).trim();
    if (!body.startsWith('@')) continue;

    const lineNo = i + 1;
    const directive = body.slice(1);
    let name: string;
    let value: string | undefined;
    const colonIdx = directive.indexOf(':');
    if (colonIdx >= 0) {
      name = directive.slice(0, colonIdx).trim().toLowerCase();
      value = directive.slice(colonIdx + 1).trim();
    } else {
      const wsMatch = /\s/.exec(directive);
      if (wsMatch) {
        name = directive.slice(0, wsMatch.index).trim().toLowerCase();
        value = directive.slice(wsMatch.index + 1).trim();
      } else {
        name = directive.trim().toLowerCase();
      }
    }

    if (name === 'transactional') {
      const lower = value?.toLowerCase();
      if (lower === 'true') {
        transactional = true;
      } else if (lower === 'false') {
        transactional = false;
      } else {
        throw new MigrationError(
          'invalid',
          `${prefix}${lineNo}: expected \`-- @transactional: true\` or \`-- @transactional: false\``,
        );
      }
    } else if (name === 'destructive') {
      if (!isDown) {
        throw new MigrationError('invalid', `${prefix}${lineNo}: \`-- @destructive\` is only valid in \`.down.sql\` files`);
      }
      destructiveFlag = true;
      if (value && value.length > 0) destructiveReason = value;
    } else {
      throw new MigrationError(
        'invalid',
        `${prefix}${lineNo}: unknown migration directive \`@${name}\` (supported: \`@transactional\`, \`@destructive\`)`,
      );
    }
  }

  return destructiveReason !== undefined
    ? { transactional, destructive: destructiveFlag, destructiveReason }
    : { transactional, destructive: destructiveFlag };
}

/**
 * Parse leading ASCII digits from a migration ID as a `BigInt`, or `null` if
 * the ID does not start with a digit.
 */
export function numericPrefix(id: string): bigint | null {
  let n = 0;
  while (n < id.length) {
    const c = id.charCodeAt(n);
    if (c < 48 || c > 57) break;
    n++;
  }
  if (n === 0) return null;
  return BigInt(id.slice(0, n));
}

/**
 * Canonical primary key stored in `_migrations.id`: the unpadded leading integer
 * when present (`'01_init'` and `'001_init'` both yield `'1'`), or the full ID
 * for non-numeric migrations. Allows re-padding or renaming files without
 * breaking migration history as long as file bytes stay identical.
 */
export function canonicalMigrationKey(id: string): string {
  const n = numericPrefix(id);
  return n !== null ? n.toString() : id;
}

/**
 * Compare two migration IDs: leading integers numerically via `BigInt` first
 * (so `0002_b` < `0010_a` < `2026112301_c`), then non-numeric IDs alphanumerically.
 */
export function compareMigrationIds(a: string, b: string): number {
  const na = numericPrefix(a);
  const nb = numericPrefix(b);
  if (na !== null && nb !== null) {
    if (na < nb) return -1;
    if (na > nb) return 1;
    return a < b ? -1 : a > b ? 1 : 0;
  }
  if (na !== null) return -1;
  if (nb !== null) return 1;
  return a < b ? -1 : a > b ? 1 : 0;
}

/**
 * Strict raw-byte SHA-256 checksum for a paired `.up.sql` / `.down.sql` migration.
 * Produces the exact same 64-char lowercase hex string as Rust `ldp_client::migrate::hash_sql_pair`.
 */
export function hashSqlPair(up: Uint8Array, down: Uint8Array): string {
  const h = new Bun.CryptoHasher('sha256');
  const lenBuf = Buffer.allocUnsafe(8);
  h.update('ldp-migration-sql-v1\0');
  lenBuf.writeBigUInt64BE(BigInt(up.byteLength), 0);
  h.update(lenBuf);
  h.update(up);
  lenBuf.writeBigUInt64BE(BigInt(down.byteLength), 0);
  h.update(lenBuf);
  h.update(down);
  return h.digest('hex');
}

/** Returns `true` if `sql` has any non-whitespace token outside `--` and nested `/* ... * /` comments. */
function hasSqlStatements(sql: string): boolean {
  let i = 0;
  const len = sql.length;
  while (i < len) {
    const ch = sql.charCodeAt(i);
    if (ch <= 32) {
      i++;
      continue;
    }
    if (ch === 45 && i + 1 < len && sql.charCodeAt(i + 1) === 45) {
      i += 2;
      while (i < len && sql.charCodeAt(i) !== 10) i++;
      continue;
    }
    if (ch === 47 && i + 1 < len && sql.charCodeAt(i + 1) === 42) {
      let depth = 1;
      i += 2;
      while (i + 1 < len && depth > 0) {
        if (sql.charCodeAt(i) === 47 && sql.charCodeAt(i + 1) === 42) {
          depth++;
          i += 2;
        } else if (sql.charCodeAt(i) === 42 && sql.charCodeAt(i + 1) === 47) {
          depth--;
          i += 2;
        } else {
          i++;
        }
      }
      if (depth > 0) i = len;
      continue;
    }
    return true;
  }
  return false;
}

function isIdentChar(ch: number): boolean {
  return (
    (ch >= 48 && ch <= 57) ||
    (ch >= 65 && ch <= 90) ||
    (ch >= 97 && ch <= 122) ||
    ch === 95
  );
}

function isIdentStart(ch: number): boolean {
  return (ch >= 65 && ch <= 90) || (ch >= 97 && ch <= 122) || ch === 95;
}

/**
 * Split a SQL script on top-level `;` boundaries (respecting `'...'`, `E'...'`,
 * `"..."`, `$tag$...$tag$`, `--` comments, and nested `/* ... * /` comments) so
 * `-- @transactional: false` migrations execute each statement outside an
 * implicit multi-statement transaction (required for `create index concurrently`).
 */
function splitSqlStatements(sql: string): string[] {
  const out: string[] = [];
  const len = sql.length;
  let start = 0;
  let i = 0;
  while (i < len) {
    const ch = sql.charCodeAt(i);
    if (ch === 45 && i + 1 < len && sql.charCodeAt(i + 1) === 45) {
      i += 2;
      while (i < len && sql.charCodeAt(i) !== 10) i++;
    } else if (ch === 47 && i + 1 < len && sql.charCodeAt(i + 1) === 42) {
      let depth = 1;
      i += 2;
      while (i + 1 < len && depth > 0) {
        if (sql.charCodeAt(i) === 47 && sql.charCodeAt(i + 1) === 42) {
          depth++;
          i += 2;
        } else if (sql.charCodeAt(i) === 42 && sql.charCodeAt(i + 1) === 47) {
          depth--;
          i += 2;
        } else {
          i++;
        }
      }
      if (depth > 0) i = len;
    } else if (ch === 39) {
      // Single-quoted string (with optional E'...' backslash escapes)
      const prev = i > 0 ? sql.charCodeAt(i - 1) : 0;
      const isEscape = (prev === 101 || prev === 69) && (i < 2 || !isIdentChar(sql.charCodeAt(i - 2)));
      i++;
      while (i < len) {
        const c = sql.charCodeAt(i);
        if (isEscape && c === 92 && i + 1 < len) {
          i += 2;
        } else if (c === 39) {
          if (i + 1 < len && sql.charCodeAt(i + 1) === 39) {
            i += 2;
          } else {
            i++;
            break;
          }
        } else {
          i++;
        }
      }
    } else if (ch === 34) {
      i++;
      while (i < len) {
        if (sql.charCodeAt(i) === 34) {
          if (i + 1 < len && sql.charCodeAt(i + 1) === 34) {
            i += 2;
          } else {
            i++;
            break;
          }
        } else {
          i++;
        }
      }
    } else if (ch === 36) {
      // Dollar-quoted string `$tag$...$tag$`
      let j = i + 1;
      if (j < len && isIdentStart(sql.charCodeAt(j))) {
        j++;
        while (j < len && isIdentChar(sql.charCodeAt(j))) j++;
      }
      if (j < len && sql.charCodeAt(j) === 36) {
        const tag = sql.slice(i, j + 1);
        const end = sql.indexOf(tag, j + 1);
        i = end >= 0 ? end + tag.length : len;
      } else {
        i++;
      }
    } else if (ch === 59) {
      const part = sql.slice(start, i);
      if (hasSqlStatements(part)) out.push(part.trim());
      i++;
      start = i;
    } else {
      i++;
    }
  }
  if (start < len) {
    const tail = sql.slice(start);
    if (hasSqlStatements(tail)) out.push(tail.trim());
  }
  return out;
}

// --- Loaded migrations & directory discovery ---------------------------------

export interface LoadedMigration {
  readonly id: string;
  readonly checksum: string;
  readonly upSql: string;
  readonly downSql: string;
  readonly upTransactional: boolean;
  readonly downTransactional: boolean;
  readonly downDestructive: boolean;
  readonly downDestructiveReason?: string;
}

const textDecoder = new TextDecoder('utf-8', { fatal: true });

/** Validate ID uniqueness, forbid duplicate leading integers, and return a sorted copy. */
export function validateAndSortMigrations(list: readonly LoadedMigration[]): LoadedMigration[] {
  const seenIds = new Set<string>();
  const seenNums = new Map<bigint, string>();
  const out = [...list];

  for (const m of out) {
    if (!m.id) {
      throw new MigrationError('invalid', 'migration id cannot be empty');
    }
    if (seenIds.has(m.id)) {
      throw new MigrationError('duplicate_id', `duplicate migration id '${m.id}'`, m.id);
    }
    seenIds.add(m.id);

    const num = numericPrefix(m.id);
    if (num !== null) {
      const prev = seenNums.get(num);
      if (prev !== undefined) {
        throw new MigrationError(
          'duplicate_number',
          `duplicate migration number ${num}: '${prev}' and '${m.id}' share the same leading integer`,
          m.id,
        );
      }
      seenNums.set(num, m.id);
    }
  }

  out.sort((a, b) => compareMigrationIds(a.id, b.id));
  return out;
}

function validateScope(scope: string): string {
  if (scope.trim().length === 0) {
    throw new MigrationError('invalid', 'migration scope cannot be empty');
  }
  if (scope.trim() !== scope) {
    throw new MigrationError('invalid', `migration scope '${scope}' must not have leading or trailing whitespace`);
  }
  return scope;
}

/** Build a `LoadedMigration` from in-memory `.up.sql` and `.down.sql` strings. */
export function sqlMigration(id: string, upSql: string, downSql: string): LoadedMigration {
  if (!id) throw new MigrationError('invalid', 'migration id cannot be empty');
  const encoder = new TextEncoder();
  const upBytes = encoder.encode(upSql);
  const downBytes = encoder.encode(downSql);
  const upDir = parseSqlDirectives(upSql, false, `${id}.up.sql`);
  const downDir = parseSqlDirectives(downSql, true, `${id}.down.sql`);
  const checksum = hashSqlPair(upBytes, downBytes);
  return {
    id,
    checksum,
    upSql,
    downSql,
    upTransactional: upDir.transactional,
    downTransactional: downDir.transactional,
    downDestructive: downDir.destructive,
    downDestructiveReason: downDir.destructiveReason,
  };
}

/**
 * Recursively collect `<id>.up.sql` / `<id>.down.sql` files under `dir`,
 * skipping dot-names and folders already walked through a symlink loop.
 */
async function collectSqlFiles(
  root: string,
  dir: string,
  ups: Map<string, string>,
  downs: Map<string, string>,
  visited: Set<string>,
): Promise<void> {
  let canon: string;
  let entries;
  try {
    canon = await realpath(dir);
    entries = await readdir(dir, { withFileTypes: true });
  } catch (e) {
    throw new MigrationError('invalid', `cannot read migrations directory '${dir}': ${String(e)}`);
  }
  if (visited.has(canon)) return;
  visited.add(canon);
  entries.sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));

  for (const entry of entries) {
    const name = entry.name;
    if (name.startsWith('.')) continue;
    const path = join(dir, name);
    const isDir = entry.isDirectory() || (entry.isSymbolicLink() && (await stat(path).catch(() => null))?.isDirectory());
    if (isDir) {
      await collectSqlFiles(root, path, ups, downs, visited);
      continue;
    }
    let id: string;
    let map: Map<string, string>;
    if (name.endsWith('.up.sql')) {
      id = name.slice(0, -'.up.sql'.length);
      map = ups;
    } else if (name.endsWith('.down.sql')) {
      id = name.slice(0, -'.down.sql'.length);
      map = downs;
    } else if (name.endsWith('.sql')) {
      throw new MigrationError(
        'missing_pair',
        `SQL migration '${relative(root, path)}' must come in paired '<id>.up.sql' and '<id>.down.sql' files`,
      );
    } else {
      continue;
    }
    if (!id) throw new MigrationError('invalid', `empty migration id for '${relative(root, path)}'`);
    const prev = map.get(id);
    if (prev !== undefined) {
      throw new MigrationError(
        'duplicate_id',
        `duplicate migration file '${name}': '${relative(root, prev)}' and '${relative(root, path)}'`,
        id,
      );
    }
    map.set(id, path);
  }
}

/**
 * Scan `dir` (recursively) for paired `.up.sql` / `.down.sql` migrations,
 * validating pairs, forbidding duplicate leading integers, hashing exact raw
 * file bytes with SHA-256, and sorting in canonical order.
 *
 * Subfolders can group migrations freely (`2025/`, `old/`, ...): only file
 * names matter, so moving a file keeps its history. Each pair must sit in one
 * folder, an ID may appear once in the tree, and dot-names are skipped.
 */
export async function loadMigrationsDir(dir: string): Promise<LoadedMigration[]> {
  const absDir = resolve(dir);
  const sqlUps = new Map<string, string>();
  const sqlDowns = new Map<string, string>();
  await collectSqlFiles(absDir, absDir, sqlUps, sqlDowns, new Set());

  for (const [id, upPath] of sqlUps) {
    const downPath = sqlDowns.get(id);
    if (downPath !== undefined && dirname(upPath) !== dirname(downPath)) {
      throw new MigrationError(
        'invalid',
        `SQL migration '${id}' must keep '${relative(absDir, upPath)}' and '${relative(absDir, downPath)}' in the same folder`,
        id,
      );
    }
  }

  // Enforce paired .up.sql and .down.sql.
  for (const id of sqlUps.keys()) {
    if (!sqlDowns.has(id)) {
      throw new MigrationError('missing_pair', `SQL migration '${id}.up.sql' is missing its paired '${id}.down.sql'`, id);
    }
  }
  for (const id of sqlDowns.keys()) {
    if (!sqlUps.has(id)) {
      throw new MigrationError('missing_pair', `SQL migration '${id}.down.sql' is missing its paired '${id}.up.sql'`, id);
    }
  }

  const discovered: LoadedMigration[] = [];

  for (const [id, upPath] of sqlUps) {
    const downPath = sqlDowns.get(id)!;
    const [upBytes, downBytes] = await Promise.all([Bun.file(upPath).bytes(), Bun.file(downPath).bytes()]);
    let upSql: string;
    let downSql: string;
    try {
      upSql = textDecoder.decode(upBytes);
      downSql = textDecoder.decode(downBytes);
    } catch (e) {
      throw new MigrationError('invalid', `SQL migration '${id}' is not valid UTF-8: ${String(e)}`, id);
    }

    const upDir = parseSqlDirectives(upSql, false, upPath);
    const downDir = parseSqlDirectives(downSql, true, downPath);
    const checksum = hashSqlPair(upBytes, downBytes);

    discovered.push({
      id,
      checksum,
      upSql,
      downSql,
      upTransactional: upDir.transactional,
      downTransactional: downDir.transactional,
      downDestructive: downDir.destructive,
      downDestructiveReason: downDir.destructiveReason,
    });
  }

  return validateAndSortMigrations(discovered);
}

// --- Runner options & reports ------------------------------------------------

export interface MigrateOptions {
  /** Directory containing paired `.up.sql` / `.down.sql` files. */
  dir?: string;
  /** Pre-loaded migrations (alternative to `dir`). */
  migrations?: readonly LoadedMigration[];
  /**
   * Migration scope within the target database (default `'default'`).
   * Allows multiple independent migration streams (for example `'service'` and
   * `'management'`) to share the same database without colliding.
   */
  scope?: string;
  /** How long (ms) to wait for the distributed lock `migrations/<db>` (default `30000`). */
  lockWaitMs?: number;
  /** Lease duration (ms) for the distributed lock, renewed in the background (default `15000`). */
  lockLeaseMs?: number;
  /** Diagnostic owner tag on the distributed lock (default `'ldp-migrate'`). */
  lockOwner?: string;
}

export interface MigrateDownOptions extends MigrateOptions {
  /** Number of latest applied migrations to revert (default `1` unless `to` or `all` is set). */
  steps?: number;
  /** Revert all applied migrations strictly newer than this ID (keeping `to` applied). */
  to?: string;
  /** Revert every applied migration. */
  all?: boolean;
  /**
   * Whether destructive `down` migrations are allowed to execute (default `false`, fail-closed).
   * Pass `allowDestructiveDown: !isProduction` when calling from dev tooling.
   * When `false`, throws `MigrationError('destructive_down')` before executing any step.
   * When `true`, logs a warning and runs the rollback.
   */
  allowDestructiveDown?: boolean;
  /** Optional hook called whenever a destructive `down` runs under `allowDestructiveDown: true`. */
  onWarning?: (message: string, info: { id: string; reason?: string }) => void;
}

export interface AppliedMigration {
  id: string;
  checksum: string;
  durationMs: number;
}

export interface MigrateReport {
  applied: AppliedMigration[];
  alreadyApplied: number;
}

export interface RevertedMigration {
  id: string;
  destructive: boolean;
  durationMs: number;
}

export interface MigrateDownReport {
  reverted: RevertedMigration[];
}

export type MigrationState = 'applied' | 'pending' | 'modified' | 'missing';

export interface MigrationStatus {
  id: string;
  checksum: string;
  state: MigrationState;
  destructiveDown: boolean;
  appliedAt?: string;
  durationMs?: number;
}

interface AppliedRow {
  id: string;
  name: string;
  checksum: string;
  appliedAt: string;
  durationMs: number;
}

// --- Runner implementation ---------------------------------------------------

async function resolveMigrations(opts: MigrateOptions): Promise<LoadedMigration[]> {
  if (opts.dir !== undefined && opts.migrations !== undefined) {
    throw new MigrationError('invalid', 'pass either `dir` or `migrations`, not both');
  }
  if (opts.dir !== undefined) {
    return loadMigrationsDir(opts.dir);
  }
  if (opts.migrations !== undefined) {
    return validateAndSortMigrations(opts.migrations);
  }
  throw new MigrationError('invalid', 'either `dir` or `migrations` is required');
}

async function fetchAppliedRows(
  client: Client,
  database: string,
  scope: string,
  allowMissingTable: boolean,
): Promise<AppliedRow[]> {
  let ans: SqlAnswer;
  try {
    ans = await client.db(database).sql(
      'select id, name, checksum, applied_at::text, duration_ms from _migrations where scope = $1',
      [scope],
    );
  } catch (e) {
    if (allowMissingTable && e instanceof SqlError && e.code === '42P01') {
      return [];
    }
    throw e;
  }
  const rows = ans.results[0]?.rows ?? [];
  return rows.map((r) => ({
    id: String(r[0] ?? ''),
    name: String(r[1] ?? ''),
    checksum: String(r[2] ?? ''),
    appliedAt: String(r[3] ?? ''),
    durationMs: Number(r[4] ?? 0),
  }));
}

function verifyHistory(
  migrations: readonly LoadedMigration[],
  appliedRows: readonly AppliedRow[],
  checkOutOfOrder: boolean,
): Map<string, AppliedRow> {
  const byKey = new Map<string, LoadedMigration>();
  for (const m of migrations) byKey.set(canonicalMigrationKey(m.id), m);

  const appliedMap = new Map<string, AppliedRow>();
  for (const row of appliedRows) {
    const m = byKey.get(row.id);
    if (!m) {
      throw new MigrationError(
        'missing_applied',
        `applied migration '${row.name}' is missing from the local migrations list`,
        row.name,
      );
    }
    if (row.checksum !== m.checksum) {
      throw new MigrationError(
        'checksum_mismatch',
        `migration '${m.id}' was modified after being applied (stored checksum ${row.checksum}, current ${m.checksum})`,
        m.id,
      );
    }
    appliedMap.set(row.id, row);
  }

  if (checkOutOfOrder && appliedMap.size > 0) {
    let lastAppliedIdx = -1;
    for (let i = migrations.length - 1; i >= 0; i--) {
      if (appliedMap.has(canonicalMigrationKey(migrations[i]!.id))) {
        lastAppliedIdx = i;
        break;
      }
    }
    if (lastAppliedIdx >= 0) {
      const lastId = migrations[lastAppliedIdx]!.id;
      for (let i = 0; i < lastAppliedIdx; i++) {
        const m = migrations[i]!;
        if (!appliedMap.has(canonicalMigrationKey(m.id))) {
          throw new MigrationError(
            'out_of_order',
            `migration '${m.id}' sorts before already-applied migration '${lastId}'`,
            m.id,
          );
        }
      }
    }
  }

  return appliedMap;
}

/**
 * Acquire distributed lock `migrations/<database>`, verify write-only migration
 * history for `scope` in `_migrations`, and apply all pending migrations in order.
 */
export async function migrate(client: Client, database: string, opts: MigrateOptions): Promise<MigrateReport> {
  const scope = validateScope(opts.scope ?? DEFAULT_MIGRATION_SCOPE);
  const migrations = await resolveMigrations(opts);
  const lockName = `migrations/${database}`;
  const lockWaitMs = opts.lockWaitMs ?? DEFAULT_LOCK_WAIT_MS;
  const lockLeaseMs = opts.lockLeaseMs ?? DEFAULT_LOCK_LEASE_MS;
  const lockOwner = opts.lockOwner ?? DEFAULT_LOCK_OWNER;

  const lock = await client.lock(lockName, {
    mode: 'write',
    waitMs: lockWaitMs,
    leaseMs: lockLeaseMs,
    owner: lockOwner,
  });
  if (!lock) {
    throw new MigrationError('lock_busy', `could not acquire migration lock '${lockName}' within ${lockWaitMs} ms`);
  }

  try {
    const db = client.db(database);
    await db.sql(CREATE_TABLE_SQL);
    const appliedRows = await fetchAppliedRows(client, database, scope, false);
    const appliedMap = verifyHistory(migrations, appliedRows, true);
    const alreadyApplied = appliedMap.size;
    const newlyApplied: AppliedMigration[] = [];

    for (const m of migrations) {
      const key = canonicalMigrationKey(m.id);
      if (appliedMap.has(key)) continue;
      if (lock.lost) {
        throw new MigrationError('lock_lost', `migration lock '${lockName}' was lost before running '${m.id}'`, m.id);
      }

      const t0 = nowMs();
      if (m.upTransactional) {
        const begun = await db.sql('begin');
        const session = begun.session;
        if (!session) throw new MigrationError('failed', 'BEGIN did not return a transaction session', m.id);
        try {
          if (hasSqlStatements(m.upSql)) {
            await db.sql(m.upSql, [], { session });
          }
          const durationMs = Math.max(0, Math.round(nowMs() - t0));
          await db.sql(
            'insert into _migrations (scope, id, name, checksum, duration_ms) values ($1, $2, $3, $4, $5)',
            [scope, key, m.id, m.checksum, durationMs],
            { session },
          );
          if (lock.lost) {
            throw new MigrationError('lock_lost', `migration lock '${lockName}' was lost before committing '${m.id}'`, m.id);
          }
          await db.sql('commit', [], { session });
          newlyApplied.push({ id: m.id, checksum: m.checksum, durationMs });
        } catch (err) {
          try {
            await db.sql('rollback', [], { session });
          } catch {
            // Ignore rollback failure.
          }
          throw err;
        }
      } else {
        for (const stmt of splitSqlStatements(m.upSql)) {
          if (lock.lost) {
            throw new MigrationError('lock_lost', `migration lock '${lockName}' was lost before running '${m.id}'`, m.id);
          }
          await db.sql(stmt);
        }
        if (lock.lost) {
          throw new MigrationError('lock_lost', `migration lock '${lockName}' was lost before recording '${m.id}'`, m.id);
        }
        const durationMs = Math.max(0, Math.round(nowMs() - t0));
        await db.sql(
          'insert into _migrations (scope, id, name, checksum, duration_ms) values ($1, $2, $3, $4, $5)',
          [scope, key, m.id, m.checksum, durationMs],
        );
        newlyApplied.push({ id: m.id, checksum: m.checksum, durationMs });
      }
    }

    return { applied: newlyApplied, alreadyApplied };
  } finally {
    try {
      await lock.release();
    } catch {
      // Ignore release errors on lost/expired locks.
    }
  }
}

/**
 * Roll back applied migrations in `scope` in reverse order under the distributed
 * lock `migrations/<database>`. Refuses any destructive `down` before executing
 * anything unless `allowDestructiveDown: true` is explicitly passed.
 */
export async function migrateDown(
  client: Client,
  database: string,
  opts: MigrateDownOptions,
): Promise<MigrateDownReport> {
  const targetCount = (opts.all ? 1 : 0) + (opts.to !== undefined ? 1 : 0) + (opts.steps !== undefined ? 1 : 0);
  if (targetCount > 1) {
    throw new MigrationError('invalid', 'specify at most one of all, to, or steps');
  }
  if (opts.steps !== undefined && (!Number.isInteger(opts.steps) || opts.steps < 0)) {
    throw new MigrationError('invalid', `steps must be a non-negative integer, got ${opts.steps}`);
  }
  const scope = validateScope(opts.scope ?? DEFAULT_MIGRATION_SCOPE);
  const migrations = await resolveMigrations(opts);
  const lockName = `migrations/${database}`;
  const lockWaitMs = opts.lockWaitMs ?? DEFAULT_LOCK_WAIT_MS;
  const lockLeaseMs = opts.lockLeaseMs ?? DEFAULT_LOCK_LEASE_MS;
  const lockOwner = opts.lockOwner ?? DEFAULT_LOCK_OWNER;
  const allowDestructive = opts.allowDestructiveDown ?? false;

  const lock = await client.lock(lockName, {
    mode: 'write',
    waitMs: lockWaitMs,
    leaseMs: lockLeaseMs,
    owner: lockOwner,
  });
  if (!lock) {
    throw new MigrationError('lock_busy', `could not acquire migration lock '${lockName}' within ${lockWaitMs} ms`);
  }

  try {
    const db = client.db(database);
    await db.sql(CREATE_TABLE_SQL);
    const appliedRows = await fetchAppliedRows(client, database, scope, false);
    const appliedMap = verifyHistory(migrations, appliedRows, false);
    const appliedInOrder = migrations.filter((m) => appliedMap.has(canonicalMigrationKey(m.id)));

    let toRevert: LoadedMigration[];
    if (opts.all) {
      toRevert = [...appliedInOrder].reverse();
    } else if (opts.to !== undefined) {
      const targetKey = canonicalMigrationKey(opts.to);
      const idx = appliedInOrder.findIndex((m) => canonicalMigrationKey(m.id) === targetKey);
      if (idx < 0) {
        throw new MigrationError('invalid', `target migration '${opts.to}' is not currently applied`, opts.to);
      }
      toRevert = appliedInOrder.slice(idx + 1).reverse();
    } else {
      const steps = opts.steps ?? 1;
      toRevert = steps === 0 ? [] : appliedInOrder.slice(Math.max(0, appliedInOrder.length - steps)).reverse();
    }

    // Pre-flight destructive check BEFORE touching the database.
    if (!allowDestructive) {
      for (const m of toRevert) {
        if (m.downDestructive) {
          const why = m.downDestructiveReason ? ` (${m.downDestructiveReason})` : '';
          throw new MigrationError(
            'destructive_down',
            `refusing destructive down migration '${m.id}'${why}: pass allowDestructiveDown: true to override`,
            m.id,
          );
        }
      }
    }

    const reverted: RevertedMigration[] = [];
    for (const m of toRevert) {
      if (lock.lost) {
        throw new MigrationError('lock_lost', `migration lock '${lockName}' was lost before reverting '${m.id}'`, m.id);
      }
      if (m.downDestructive) {
        const why = m.downDestructiveReason ?? 'marked destructive';
        const msg = `[ldp migrate] WARNING: running destructive down migration '${m.id}' on database '${database}' (scope '${scope}', ${why})`;
        if (opts.onWarning) {
          opts.onWarning(msg, { id: m.id, reason: m.downDestructiveReason });
        } else {
          console.warn(msg);
        }
      }

      const key = canonicalMigrationKey(m.id);
      const t0 = nowMs();
      if (m.downTransactional) {
        const begun = await db.sql('begin');
        const session = begun.session;
        if (!session) throw new MigrationError('failed', 'BEGIN did not return a transaction session', m.id);
        try {
          if (hasSqlStatements(m.downSql)) {
            await db.sql(m.downSql, [], { session });
          }
          await db.sql('delete from _migrations where scope = $1 and id = $2', [scope, key], { session });
          if (lock.lost) {
            throw new MigrationError('lock_lost', `migration lock '${lockName}' was lost before committing revert of '${m.id}'`, m.id);
          }
          await db.sql('commit', [], { session });
        } catch (err) {
          try {
            await db.sql('rollback', [], { session });
          } catch {
            // Ignore rollback failure.
          }
          throw err;
        }
      } else {
        for (const stmt of splitSqlStatements(m.downSql)) {
          if (lock.lost) {
            throw new MigrationError('lock_lost', `migration lock '${lockName}' was lost before reverting '${m.id}'`, m.id);
          }
          await db.sql(stmt);
        }
        if (lock.lost) {
          throw new MigrationError('lock_lost', `migration lock '${lockName}' was lost before deleting history for '${m.id}'`, m.id);
        }
        await db.sql('delete from _migrations where scope = $1 and id = $2', [scope, key]);
      }

      const durationMs = Math.max(0, Math.round(nowMs() - t0));
      reverted.push({ id: m.id, destructive: m.downDestructive, durationMs });
    }

    return { reverted };
  } finally {
    try {
      await lock.release();
    } catch {
      // Ignore release errors on lost/expired locks.
    }
  }
}

/** Read-only status of all local and applied migrations in `scope` for `database`. */
export async function migrateStatus(client: Client, database: string, opts: MigrateOptions): Promise<MigrationStatus[]> {
  const scope = validateScope(opts.scope ?? DEFAULT_MIGRATION_SCOPE);
  const migrations = await resolveMigrations(opts);
  const appliedRows = await fetchAppliedRows(client, database, scope, true);
  const appliedMap = new Map<string, AppliedRow>(appliedRows.map((r) => [r.id, r]));

  const out: MigrationStatus[] = [];
  for (const m of migrations) {
    const key = canonicalMigrationKey(m.id);
    const row = appliedMap.get(key);
    if (row) {
      appliedMap.delete(key);
      out.push({
        id: m.id,
        checksum: m.checksum,
        state: row.checksum === m.checksum ? 'applied' : 'modified',
        destructiveDown: m.downDestructive,
        appliedAt: row.appliedAt,
        durationMs: row.durationMs,
      });
    } else {
      out.push({
        id: m.id,
        checksum: m.checksum,
        state: 'pending',
        destructiveDown: m.downDestructive,
      });
    }
  }

  const missing = [...appliedMap.values()].sort((a, b) => compareMigrationIds(a.id, b.id));
  for (const row of missing) {
    out.push({
      id: row.name,
      checksum: row.checksum,
      state: 'missing',
      destructiveDown: false,
      appliedAt: row.appliedAt,
      durationMs: row.durationMs,
    });
  }

  return out;
}
