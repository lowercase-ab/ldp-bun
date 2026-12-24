// Declarative `read_write` application startup (`setup`) and environment-driven
// connection helpers (`optionsFromEnv`, `connectFromEnv`) for Bun applications.

import { type Client, connect } from './client.ts';
import { ResourceError } from './errors.ts';
import { DEFAULT_MIGRATION_SCOPE, type LoadedMigration, type MigrateReport } from './migrate.ts';
import { provisionContainerNames, type ProvisionOptions } from './provision.ts';
import { type CollectionDef, isCollectionDef } from './schema.ts';
import type {
  AppliedCollection,
  AppliedSchedule,
  CollectionSpec,
  Options,
  ScheduleSpec,
} from './types.ts';

/** Normalize `Options.seeds` (connection string or array) into trimmed non-empty seed entries. */
export function normalizeSeeds(seeds: string | readonly string[]): string[] {
  const raw = typeof seeds === 'string' ? [seeds] : seeds;
  const out: string[] = [];
  for (let i = 0; i < raw.length; i++) {
    const parts = raw[i]!.split(',');
    for (let j = 0; j < parts.length; j++) {
      const s = parts[j]!.trim();
      if (s.length > 0) out.push(s);
    }
  }
  return out;
}

function readEnv(name: string): string | undefined {
  const v = process.env[name]?.trim();
  return v && v.length > 0 ? v : undefined;
}

function optionsFromEnvWithTokenVar(tokenVar: string, overrides: Partial<Options> = {}): Options {
  const seeds = overrides.seeds ?? readEnv('LDP_SEEDS');
  if (!seeds || normalizeSeeds(seeds).length === 0) {
    throw new Error('LDP_SEEDS environment variable (or `seeds` option) is required');
  }
  const namespace = overrides.namespace ?? readEnv('LDP_NAMESPACE');
  if (!namespace) {
    throw new Error('LDP_NAMESPACE environment variable (or `namespace` option) is required');
  }

  let token = overrides.token;
  let user = overrides.user;
  let password = overrides.password;
  if (!token && !(user && password)) {
    const envToken = readEnv(tokenVar);
    if (envToken) {
      token = envToken;
    } else {
      const envUser = readEnv('LDP_USER');
      const envPass = readEnv('LDP_PASSWORD');
      if (envUser && envPass) {
        user = envUser;
        password = envPass;
      }
    }
  }
  if (!token && !(user && password)) {
    throw new Error(`${tokenVar} (or LDP_USER and LDP_PASSWORD) environment variable is required`);
  }

  const database = overrides.database ?? readEnv('LDP_DATABASE');
  return {
    ...overrides,
    seeds,
    namespace,
    ...(token !== undefined ? { token } : {}),
    ...(user !== undefined ? { user } : {}),
    ...(password !== undefined ? { password } : {}),
    ...(database !== undefined ? { database } : {}),
  };
}

/**
 * Build binary `Options` from standard `LDP_*` environment variables, merged
 * with any explicit `overrides`:
 * - `LDP_SEEDS`: connection string (`host:7423,…?pin=…`)
 * - `LDP_NAMESPACE`: target namespace
 * - `LDP_TOKEN` (or `LDP_USER` + `LDP_PASSWORD`): credentials
 * - `LDP_DATABASE` (optional): default SQL database
 */
export function optionsFromEnv(overrides: Partial<Options> = {}): Options {
  return optionsFromEnvWithTokenVar('LDP_TOKEN', overrides);
}

/**
 * Build binary `Options` for an explicit namespace-admin bootstrap/provisioning
 * session:
 * - `LDP_SEEDS`: connection string (`host:7423,…?pin=…`)
 * - `LDP_NAMESPACE`: target namespace
 * - `LDP_ADMIN_TOKEN` (or `LDP_USER` + `LDP_PASSWORD`): admin credentials
 * - `LDP_DATABASE` (optional): default SQL database
 *
 * Deliberately does **not** fall back to `LDP_TOKEN` so runtime `read_write`
 * tokens and administrative provisioning credentials stay strictly separated.
 */
export function adminOptionsFromEnv(overrides: Partial<Options> = {}): Options {
  return optionsFromEnvWithTokenVar('LDP_ADMIN_TOKEN', overrides);
}

/** Connect to LDP using standard `LDP_*` environment variables plus any overrides. */
export function connectFromEnv(overrides: Partial<Options> = {}): Promise<Client> {
  return connect(optionsFromEnv(overrides));
}

/**
 * Connect for an explicit namespace-admin bootstrap/provisioning session using
 * `LDP_ADMIN_TOKEN` (or `LDP_USER` + `LDP_PASSWORD`; see `adminOptionsFromEnv`).
 */
export function connectAdminFromEnv(overrides: Partial<Options> = {}): Promise<Client> {
  return connect(adminOptionsFromEnv(overrides));
}

// --- Declarative `read_write` application setup ------------------------------

export interface MigrationSetup {
  /** Target SQL database (defaults to `client.defaultDatabase`). */
  database?: string;
  /** Directory containing paired `NNN_name.up.sql` / `.down.sql` files. */
  dir?: string;
  /** Pre-loaded or inline migrations (alternative to `dir`). */
  migrations?: readonly LoadedMigration[];
  /** Migration scope within the database (default `'default'`). */
  scope?: string;
  /** How long in ms to wait for the distributed migration lock (default 30 000). */
  lockWaitMs?: number;
  /** Distributed lock lease duration in ms (default 15 000). */
  lockLeaseMs?: number;
  /** Lock owner label shown in cluster diagnostics. */
  lockOwner?: string;
}

export type CollectionSetup =
  | {
      catalog: string;
      name: string;
      spec: CollectionSpec;
    }
  | {
      /** Target search catalog (overrides any `catalog` set on `collection`). */
      catalog: string;
      /** Typed collection definition from `defineCollection()`. */
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      collection: CollectionDef<string, any, any>;
    }
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  | CollectionDef<string, any, any>;

function resolveCollectionSetup(
  entry: CollectionSetup,
  declaredCatalogs: ReadonlySet<string>,
): { catalog: string; name: string; spec: CollectionSpec } {
  if (isCollectionDef(entry)) {
    const catalog = entry.catalog ?? (declaredCatalogs.size === 1 ? [...declaredCatalogs][0] : undefined);
    if (!catalog) {
      const reason =
        declaredCatalogs.size === 0
          ? 'no catalog is declared in `containers` / `catalogs`'
          : `multiple catalogs are declared (${[...declaredCatalogs].sort().join(', ')})`;
      throw new Error(
        `setup collection '${entry.name}' has no target catalog (${reason}); pass { catalog: '...', collection: def }, set \`catalog\` in defineCollection('${entry.name}', { catalog: '...', fields }), or declare a single catalog`,
      );
    }
    return { catalog, name: entry.name, spec: entry.toSpec() };
  }
  if ('collection' in entry) {
    return { catalog: entry.catalog, name: entry.collection.name, spec: entry.collection.toSpec() };
  }
  return {
    catalog: entry.catalog,
    name: entry.name,
    spec: isCollectionDef(entry.spec) ? entry.spec.toSpec() : entry.spec,
  };
}

export interface ScheduleSetup {
  name: string;
  spec: ScheduleSpec;
}

/**
 * Declarative `read_write` startup plan executed by `client.setup(opts)`.
 *
 * Verifies that all admin-provisioned containers exist (failing fast with
 * actionable `ldp admin` instructions if any are missing), then applies SQL
 * migrations, ensures search collections, and ensures schedules — all using a
 * `read_write` API token.
 */
export interface SetupOptions {
  /**
   * Optional shared `ProvisionOptions` manifest (same object passed to
   * `admin.admin().provision(CONTAINERS)`). Only the declared container names
   * are verified to exist — `setup` never calls admin creation APIs.
   */
  containers?: ProvisionOptions;
  /** SQL databases that must already exist (created by an admin). */
  databases?: readonly string[];
  /** Search catalogs that must already exist (created by an admin). */
  catalogs?: readonly string[];
  /** KV stores that must already exist (created by an admin). */
  kvStores?: readonly string[];
  /** @deprecated The older name of `kvStores`. */
  kvs?: readonly string[];
  /** Queues that must already exist (created by an admin). */
  queues?: readonly string[];
  /** SQL migrations to apply (supports multiple databases and multiple scopes). */
  migrations?: readonly MigrationSetup[];
  /** Search collections to ensure inside their catalogs (`read_write`). */
  collections?: readonly CollectionSetup[];
  /** Recurring schedules to ensure (`read_write`). */
  schedules?: readonly ScheduleSetup[];
}

export interface SetupReport {
  migrations: Array<{ database: string; scope: string; report: MigrateReport }>;
  collections: Array<{ catalog: string; name: string; applied: AppliedCollection }>;
  schedules: Array<{ name: string; applied: AppliedSchedule }>;
}

/**
 * Execute a declarative `read_write` startup plan against `client`.
 * Never calls admin container-creation APIs.
 */
export async function runSetup(client: Client, opts: SetupOptions): Promise<SetupReport> {
  const ns = client.namespace;

  // Resolve target database for each migration upfront.
  const resolvedMigrations = (opts.migrations ?? []).map((entry) => {
    const database = entry.database ?? client.defaultDatabase;
    if (!database) {
      throw new Error(
        'setup migration target is missing `database` (set `database` on the migration entry or on connect options)',
      );
    }
    return { ...entry, database };
  });

  // 1. Collect unique required containers (shared manifest + explicit + implied).
  const manifest = opts.containers ? provisionContainerNames(opts.containers) : null;
  const needDbs = new Set<string>([...(manifest?.databases ?? []), ...(opts.databases ?? [])]);
  for (const m of resolvedMigrations) needDbs.add(m.database);
  const declaredCatalogs = new Set<string>([...(manifest?.catalogs ?? []), ...(opts.catalogs ?? [])]);
  const resolvedCollections = (opts.collections ?? []).map((c) => resolveCollectionSetup(c, declaredCatalogs));
  const needCatalogs = new Set<string>(declaredCatalogs);
  for (const c of resolvedCollections) needCatalogs.add(c.catalog);
  const needKvs = new Set<string>([...(manifest?.kvStores ?? []), ...(opts.kvStores ?? []), ...(opts.kvs ?? [])]);
  const needQueues = new Set<string>([...(manifest?.queues ?? []), ...(opts.queues ?? [])]);

  // 2. Verify all required containers exist in parallel (read_only+ list calls)
  //    and fail fast with one clear error listing every missing container.
  const [existingDbs, existingCatalogs, existingKvs, existingQueues] = await Promise.all([
    needDbs.size > 0 ? client.listDatabases().then((list) => new Set(list.map((d) => d.name))) : null,
    needCatalogs.size > 0 ? client.listCatalogs().then((list) => new Set(list.map((c) => c.name))) : null,
    needKvs.size > 0 ? client.listKvStores().then((list) => new Set(list.map((k) => k.name))) : null,
    needQueues.size > 0 ? client.listQueues().then((list) => new Set(list.map((q) => q.name))) : null,
  ]);

  const missing: string[] = [];
  if (existingDbs) {
    for (const name of [...needDbs].sort()) {
      if (!existingDbs.has(name)) {
        missing.push(`database '${name}' (\`ldp admin db create ${name} -n ${ns}\`)`);
      }
    }
  }
  if (existingCatalogs) {
    for (const name of [...needCatalogs].sort()) {
      if (!existingCatalogs.has(name)) {
        missing.push(`catalog '${name}' (\`ldp admin catalog create ${name} -n ${ns}\`)`);
      }
    }
  }
  if (existingKvs) {
    for (const name of [...needKvs].sort()) {
      if (!existingKvs.has(name)) {
        missing.push(`KV store '${name}' (\`ldp admin kv-store create ${name} -n ${ns}\`)`);
      }
    }
  }
  if (existingQueues) {
    for (const name of [...needQueues].sort()) {
      if (!existingQueues.has(name)) {
        missing.push(`queue '${name}' (\`ldp admin queue create ${name} -n ${ns}\`)`);
      }
    }
  }

  if (missing.length > 0) {
    const lines = missing.map((m) => `  - ${m}`).join('\n');
    throw new ResourceError(
      404,
      `missing namespace resources in '${ns}' (ask a namespace admin to create them in the web UI or via \`ldp admin\`):\n${lines}`,
    );
  }

  const report: SetupReport = {
    migrations: [],
    collections: [],
    schedules: [],
  };

  // 3. Apply SQL migrations (multi-database & multi-scope).
  for (const m of resolvedMigrations) {
    const scope = m.scope ?? DEFAULT_MIGRATION_SCOPE;
    const migReport = await client.db(m.database).migrate({
      ...(m.dir !== undefined ? { dir: m.dir } : {}),
      ...(m.migrations !== undefined ? { migrations: m.migrations } : {}),
      scope,
      ...(m.lockWaitMs !== undefined ? { lockWaitMs: m.lockWaitMs } : {}),
      ...(m.lockLeaseMs !== undefined ? { lockLeaseMs: m.lockLeaseMs } : {}),
      ...(m.lockOwner !== undefined ? { lockOwner: m.lockOwner } : {}),
    });
    report.migrations.push({ database: m.database, scope, report: migReport });
  }

  // 4. Ensure search collections inside their catalogs (read_write).
  for (const col of resolvedCollections) {
    const applied = await client.catalog(col.catalog).ensureCollection(col.name, col.spec);
    report.collections.push({ catalog: col.catalog, name: col.name, applied });
  }

  // 5. Ensure recurring schedules (read_write).
  for (const sched of opts.schedules ?? []) {
    const applied = await client.schedule(sched.name).ensure(sched.spec);
    report.schedules.push({ name: sched.name, applied });
  }

  return report;
}
