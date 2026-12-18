// `ldp-bun migrate up | down | status`: SQL database migrations from the
// command line, over the binary client protocol (paired `.up.sql` /
// `.down.sql` files, see `../migrate.ts`). Several independent migration
// scopes can share one database or target different ones (`--scope`, or
// `[migrations.<name>]` sections in `ldp.toml`). Never run by file watchers.

import { isAbsolute, join } from 'node:path';
import { Client } from '../client.ts';
import { DEFAULT_MIGRATION_SCOPE, loadMigrationsDir, migrate, migrateDown, migrateStatus } from '../migrate.ts';
import { type DevConfig, envOpt, loadDevConfig, type MigrationScopeConfig } from './config.ts';

export interface MigrateTarget {
  db: string;
  scope: string;
  dir: string;
}

export function targetLabel(t: MigrateTarget): string {
  return t.scope === DEFAULT_MIGRATION_SCOPE ? t.db : `${t.db}/${t.scope}`;
}

function missingDatabase(): Error {
  return new Error('missing database: set `database` in ldp.toml, LDP_DATABASE, or --db');
}

function targetFromSection(
  cfg: DevConfig,
  name: string,
  section: MigrationScopeConfig,
  dbOverride: string | undefined,
): MigrateTarget {
  const db = dbOverride ?? section.database ?? cfg.database;
  if (db === undefined) {
    throw new Error(
      `missing database for migration scope '${name}': set \`database\` in [migrations.${name}], top-level \`database\`, LDP_DATABASE, or --db`,
    );
  }
  return {
    db,
    scope: section.scope ?? name,
    dir: section.dir ?? join(cfg.baseDir, 'migrations', name),
  };
}

/** Which (database, scope, directory) triples a `migrate` command acts on. */
export function resolveTargets(
  cfg: DevConfig,
  cwd: string,
  dbFlag?: string,
  scopeFlag?: string,
  dirFlag?: string,
): MigrateTarget[] {
  const defaultDir = cfg.migrations ?? join(cfg.baseDir, 'migrations');
  if (dirFlag !== undefined) {
    const db = dbFlag ?? cfg.database;
    if (db === undefined) throw missingDatabase();
    return [
      {
        db,
        scope: scopeFlag ?? cfg.scope ?? DEFAULT_MIGRATION_SCOPE,
        dir: isAbsolute(dirFlag) ? dirFlag : join(cwd, dirFlag),
      },
    ];
  }
  const sections = [...cfg.migrationScopes.entries()];
  if (scopeFlag !== undefined) {
    const section = cfg.migrationScopes.get(scopeFlag);
    if (section) return [targetFromSection(cfg, scopeFlag, section, dbFlag)];
    // A `[migrations.<name>]` with an explicit `scope = "<scopeFlag>"`.
    const matched = sections
      .filter(([, s]) => s.scope === scopeFlag)
      .map(([name, s]) => targetFromSection(cfg, name, s, dbFlag));
    if (matched.length) return matched;
    const db = dbFlag ?? cfg.database;
    if (db === undefined) throw missingDatabase();
    return [{ db, scope: scopeFlag, dir: defaultDir }];
  }
  if (dbFlag !== undefined) {
    const matched = sections
      .filter(([, s]) => (s.database ?? cfg.database) === dbFlag)
      .map(([name, s]) => targetFromSection(cfg, name, s, dbFlag));
    if (matched.length) return matched;
    return [{ db: dbFlag, scope: cfg.scope ?? DEFAULT_MIGRATION_SCOPE, dir: defaultDir }];
  }
  if (sections.length) return sections.map(([name, s]) => targetFromSection(cfg, name, s, undefined));
  if (cfg.database === undefined) throw missingDatabase();
  return [{ db: cfg.database, scope: cfg.scope ?? DEFAULT_MIGRATION_SCOPE, dir: defaultDir }];
}

export interface MigrateCliOptions {
  cwd?: string;
  config?: string;
  seeds?: string[];
  /** Cluster fingerprint when the seeds carry no `?pin=` (default `LDP_PIN`). */
  pin?: string;
  namespace?: string;
  token?: string;
  database?: string;
  scope?: string;
  dir?: string;
  /** How long (ms) to wait for the distributed migration lock (default 30000). */
  lockWaitMs?: number;
}

export type MigrateCommand =
  | { kind: 'up' }
  | { kind: 'status' }
  | { kind: 'down'; steps?: number; to?: string; all?: boolean; allowDestructive?: boolean };

/** Run one `migrate` command, printing what happens. Throws on failure. */
export async function runMigrate(command: MigrateCommand, opts: MigrateCliOptions = {}): Promise<void> {
  const cwd = opts.cwd ?? process.cwd();
  const cfg = loadDevConfig(cwd, opts.config);
  const namespace = opts.namespace ?? cfg.namespace;
  if (namespace === undefined) {
    throw new Error('missing namespace: set `namespace` in ldp.toml, LDP_NAMESPACE, or --namespace');
  }
  const token = opts.token ?? cfg.token;
  const user = process.env.LDP_BOOTSTRAP_ADMIN || undefined;
  const password = process.env.LDP_BOOTSTRAP_PASSWORD || undefined;
  if (token === undefined && !(user && password)) {
    throw new Error('missing credentials: set `token` in ldp.toml, LDP_TOKEN, LDP_BOOTSTRAP_TOKEN, or --token');
  }
  const targets = resolveTargets(cfg, cwd, opts.database, opts.scope, opts.dir);
  const seeds = opts.seeds?.length ? opts.seeds : cfg.seeds;

  await using client = await Client.connect({
    seeds,
    pin: opts.pin ?? envOpt('LDP_PIN'),
    namespace,
    ...(token !== undefined ? { token } : { user, password }),
    name: 'ldp-bun-migrate',
  });
  const lockWaitMs = opts.lockWaitMs ?? 30_000;

  for (const target of targets) {
    const label = targetLabel(target);
    const migrations = await loadMigrationsDir(target.dir);
    const base = { migrations, scope: target.scope, lockWaitMs };
    if (command.kind === 'status') {
      const statuses = await migrateStatus(client, target.db, base);
      console.log(`[${label}] ${statuses.length} migration(s):`);
      for (const s of statuses) {
        const state = { applied: 'applied ', pending: 'pending ', modified: 'MODIFIED', missing: 'MISSING ' }[s.state];
        const extra = s.appliedAt !== undefined && s.durationMs !== undefined ? ` (${s.appliedAt}, ${s.durationMs}ms)` : '';
        console.log(`  ${state}  ${s.id}${extra}`);
      }
    } else if (command.kind === 'up') {
      const report = await migrate(client, target.db, base);
      if (report.applied.length === 0) {
        console.log(`[${label}] up to date (${report.alreadyApplied} applied)`);
      } else {
        for (const a of report.applied) console.log(`[${label}] applied ${a.id} (${a.durationMs}ms)`);
        console.log(
          `[${label}] applied ${report.applied.length} migration(s) (${report.alreadyApplied + report.applied.length} total)`,
        );
      }
    } else {
      const report = await migrateDown(client, target.db, {
        ...base,
        ...(command.all ? { all: true } : command.to !== undefined ? { to: command.to } : { steps: command.steps ?? 1 }),
        allowDestructiveDown: !!command.allowDestructive,
        onWarning: (message) => console.error(`[${label}] warning: ${message}`),
      });
      if (report.reverted.length === 0) {
        console.log(`[${label}] nothing to roll back`);
      } else {
        for (const r of report.reverted) {
          console.log(`[${label}] reverted ${r.id}${r.destructive ? ' [destructive]' : ''} (${r.durationMs}ms)`);
        }
      }
    }
  }
}
