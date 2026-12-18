#!/usr/bin/env bun
// `ldp-bun`: project tooling for Bun apps on ldp, run from the app's own
// dependencies (`bunx ldp-bun …` or a package.json script). Needs only a
// reachable server, never the `ldp` binary:
//
//   ldp-bun types [--watch] [--prepare] [--offline] [--check] …
//   ldp-bun migrate up | down [--steps N | --to ID | --all] [--allow-destructive] | status …
//   ldp-bun skill export [dir]
//
// Settings come from `ldp.toml` (found walking up from the working
// directory), `.env` / `.env.local` and `LDP_*` variables; flags win.

import { parseArgs } from 'node:util';
import { Client } from '../client.ts';
import { envOpt, loadDevConfig } from './config.ts';
import { type MigrateCommand, runMigrate } from './migrate.ts';
import { DEFAULT_SKILL_DIR, exportSkill, exportSkillFrom } from './skill.ts';
import { generateTypes, watchTypes } from './types.ts';

const USAGE = `usage:
  ldp-bun types [options]
      --config <path>      ldp.toml (default: found walking up from the working directory)
  -s, --seeds <list>       connection string, comma-separated (last one with ?pin=; LDP_SEEDS)
      --url <url>          describe over this data-port URL instead (only for older nodes)
  -n, --namespace <ns>     namespace (LDP_NAMESPACE)
      --token <token>      API token (LDP_TOKEN)
      --db <name>          default SQL database (LDP_DATABASE)
      --int <mode>         JS type of SQL int: number | bigint | string
      --include <path>     directory or file to scan (repeatable; default [bun].include, src, or .)
      --out <path>         output .d.ts (default .ldp/queries.d.ts)
      --cache <path>       offline query cache (default .ldp/queries.json)
      --module <name>      module to augment (default ldp or ldp-bun, from package.json)
      --types <path>       file exporting custom types used in \`as :Type\` overrides
      --prepare            also write the offline query cache (commit it)
      --offline            verify against the offline cache, without a server
      --sim                describe against ldp simulate (binary, Docker, or LDP_SIM_URL), auto-migrating from ldp.toml
      --migrations <path>  migrations directory override for --sim
      --sim-bin <path>     explicit ldp binary path for --sim
      --sim-image <image>  Docker image override for --sim
      --check              exit non-zero when generated files are out of date (writes nothing)
      --watch              regenerate when query files change (re-migrates in-memory with --sim)

  ldp-bun migrate <up | down | status> [options]
      --config <path>      ldp.toml
  -s, --seeds <list>       client endpoints, comma-separated (last one with ?pin=)
      --pin <fingerprint>  cluster fingerprint when the seeds have no ?pin= (LDP_PIN)
  -n, --namespace <ns>     namespace (LDP_NAMESPACE)
      --token <token>      API token (LDP_TOKEN)
      --db <name>          database (or selects [migrations.*] sections)
      --scope <name>       migration scope (default "default", or selects [migrations.<scope>])
      --dir <path>         migrations directory (default migrations in ldp.toml or ./migrations)
      --lock-wait <dur>    how long to wait for the migration lock (30s, 2m, …; default 30s)
    down only:
      --steps <n>          number of migrations to roll back (default 1)
      --to <id>            roll back everything newer than this migration
      --all                roll back every applied migration
      --allow-destructive  permit rollbacks marked -- @destructive

  ldp-bun skill export [dir]   write the agent skill from the node (default dir ${DEFAULT_SKILL_DIR})
      --config <path>      ldp.toml
  -s, --seeds <list>       connection string (LDP_SEEDS; with LDP_NAMESPACE and LDP_TOKEN)
      --url <url>          fetch from this data-port URL instead, without a token
`;

/** A duration flag with a unit (`500ms`, `30s`, `15m`, `2h`, `30d`, or `1h30m`), in ms; `0` is zero. */
function durationMs(flag: string, text: string): number {
  if (text.trim() === '0') return 0;
  const units: Record<string, number> = { ms: 1, s: 1000, m: 60_000, h: 3_600_000, d: 86_400_000 };
  const parts = [...text.trim().matchAll(/(\d+(?:\.\d+)?)(ms|s|m|h|d)/g)];
  if (parts.length === 0 || parts.map((p) => p[0]).join('') !== text.trim()) {
    fail(`--${flag} '${text}' is not a duration with a unit (like 500ms, 30s, 15m, 2h or 30d)`);
  }
  return Math.round(parts.reduce((sum, p) => sum + Number(p[1]) * units[p[2]!]!, 0));
}

function fail(message: string): never {
  console.error(message);
  process.exit(1);
}

const [command, ...rest] = Bun.argv.slice(2);

try {
  if (command === 'types') {
    const { values } = parseArgs({
      args: rest,
      options: {
        config: { type: 'string' },
        seeds: { type: 'string', short: 's', multiple: true },
        url: { type: 'string' },
        namespace: { type: 'string', short: 'n' },
        token: { type: 'string' },
        db: { type: 'string' },
        database: { type: 'string' },
        int: { type: 'string' },
        include: { type: 'string', multiple: true },
        out: { type: 'string' },
        cache: { type: 'string' },
        module: { type: 'string' },
        types: { type: 'string' },
        prepare: { type: 'boolean' },
        offline: { type: 'boolean' },
        sim: { type: 'boolean' },
        migrations: { type: 'string' },
        'sim-bin': { type: 'string' },
        'sim-image': { type: 'string' },
        check: { type: 'boolean' },
        watch: { type: 'boolean' },
        help: { type: 'boolean', short: 'h' },
      },
    });
    if (values.help) {
      console.log(USAGE);
      process.exit(0);
    }
    const opts = {
      ...values,
      seeds: values.seeds?.flatMap((s) => s.split(',')).map((s) => s.trim()).filter(Boolean),
      database: values.db ?? values.database,
      migrationsDir: values.migrations,
      simBin: values['sim-bin'],
      simImage: values['sim-image'],
    };
    if (values.watch) {
      const stop = new AbortController();
      process.on('SIGINT', () => stop.abort());
      await watchTypes(opts, stop.signal);
      process.exit(0);
    }
    process.exit((await generateTypes(opts)) ? 0 : 1);
  } else if (command === 'migrate') {
    const { values, positionals } = parseArgs({
      args: rest,
      allowPositionals: true,
      options: {
        config: { type: 'string' },
        seeds: { type: 'string', short: 's', multiple: true },
        pin: { type: 'string' },
        namespace: { type: 'string', short: 'n' },
        token: { type: 'string' },
        db: { type: 'string' },
        database: { type: 'string' },
        scope: { type: 'string' },
        dir: { type: 'string' },
        'lock-wait': { type: 'string' },
        steps: { type: 'string' },
        to: { type: 'string' },
        all: { type: 'boolean' },
        'allow-destructive': { type: 'boolean' },
        help: { type: 'boolean', short: 'h' },
      },
    });
    if (values.help) {
      console.log(USAGE);
      process.exit(0);
    }
    const sub = positionals[0];
    let cmd: MigrateCommand;
    if (sub === 'up' || sub === 'status') {
      cmd = { kind: sub };
    } else if (sub === 'down') {
      const picked = [values.steps !== undefined, values.to !== undefined, !!values.all].filter(Boolean).length;
      if (picked > 1) fail('migrate down: give only one of --steps, --to, --all');
      const steps = values.steps === undefined ? undefined : Number(values.steps);
      if (steps !== undefined && !(Number.isInteger(steps) && steps >= 0)) fail(`invalid --steps '${values.steps}'`);
      cmd = { kind: 'down', steps, to: values.to, all: values.all, allowDestructive: values['allow-destructive'] };
    } else {
      fail(USAGE);
    }
    const lockWaitMs = values['lock-wait'] === undefined ? undefined : durationMs('lock-wait', values['lock-wait']);
    await runMigrate(cmd, {
      config: values.config,
      seeds: values.seeds?.flatMap((s) => s.split(',')).map((s) => s.trim()).filter(Boolean),
      pin: values.pin,
      namespace: values.namespace,
      token: values.token,
      database: values.db ?? values.database,
      scope: values.scope,
      dir: values.dir,
      lockWaitMs,
    });
    process.exit(0);
  } else if (command === 'skill') {
    const { values, positionals } = parseArgs({
      args: rest,
      allowPositionals: true,
      options: {
        config: { type: 'string' },
        url: { type: 'string' },
        seeds: { type: 'string', short: 's', multiple: true },
        help: { type: 'boolean', short: 'h' },
      },
    });
    if (values.help) {
      console.log(USAGE);
      process.exit(0);
    }
    if (positionals[0] !== 'export' || positionals.length > 2) fail(USAGE);
    const dir = positionals[1] ?? DEFAULT_SKILL_DIR;
    const cfg = loadDevConfig(process.cwd(), values.config);
    const seeds = values.seeds?.flatMap((s) => s.split(',')).map((s) => s.trim()).filter(Boolean);
    // Over the connection string when there is one to sign in with; else the
    // data port (no token needed there).
    const url = values.url ?? (cfg.namespace && cfg.token && (seeds?.length || cfg.seedsSet) ? undefined : cfg.url);
    let written: string[];
    let from: string;
    if (url !== undefined) {
      written = await exportSkill(url, dir);
      from = url;
    } else {
      if (!cfg.namespace || !cfg.token) {
        fail('ldp-bun skill export: set LDP_SEEDS, LDP_NAMESPACE and LDP_TOKEN (or pass --url <data-port URL>)');
      }
      await using client = await Client.connect({
        seeds: seeds?.length ? seeds : cfg.seeds,
        pin: envOpt('LDP_PIN'),
        namespace: cfg.namespace,
        token: cfg.token,
        name: 'ldp-bun-skill',
      });
      written = await exportSkillFrom(client, dir);
      from = (seeds?.length ? seeds : cfg.seeds).join(',').replace(/\?.*$/, '');
    }
    console.log(`wrote the ldp skill (${written.length} files) from ${from} to ${dir}`);
    console.log(`start at ${written.find((p) => p.endsWith('SKILL.md')) ?? dir}`);
    process.exit(0);
  } else if (command === undefined || command === 'help' || command === '--help' || command === '-h') {
    console.log(USAGE);
  } else {
    fail(`unknown command '${command}'\n\n${USAGE}`);
  }
} catch (e) {
  fail(`ldp-bun ${command}: ${(e as Error)?.message ?? e}`);
}
