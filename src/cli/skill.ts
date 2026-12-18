// `ldp-bun skill export [dir]`: write the agent skill (the Markdown that
// teaches a coding agent to use ldp) from a running node into a folder,
// without the `ldp` binary. The node serves it over the client protocol (the
// connection string in `LDP_SEEDS`) and, without sign-in, on its data port.
// The files match what `ldp skill export` writes for that node's release.

import { existsSync, mkdirSync, readFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import type { Client } from '../client.ts';

/** The default folder, where Claude Code looks for project skills. */
export const DEFAULT_SKILL_DIR = '.claude/skills/ldp';

export interface BundledSkillFileMeta {
  readonly name: string;
  readonly title: string;
  readonly summary: string;
}

/** Matches `FILES` in `ldp/crates/server/src/skill.rs` (root first). */
export const BUNDLED_SKILL_FILES: readonly BundledSkillFileMeta[] = [
  {
    name: 'SKILL.md',
    title: 'LDP',
    summary: 'What LDP is, its concepts and semantics, and which file to read next',
  },
  {
    name: 'bun.md',
    title: 'Bun client',
    summary: 'Bun (>= 1.4.5) servers, and the browser half of Bun apps',
  },
  {
    name: 'rust.md',
    title: 'Rust client',
    summary: 'Rust (tokio), with compile-time checked SQL and migrations',
  },
  {
    name: 'typescript.md',
    title: 'Node / TypeScript client',
    summary: 'Node.js and other non-Bun JavaScript runtimes',
  },
  {
    name: 'http.md',
    title: 'HTTP API',
    summary: 'Any other language, plain browser fetch, or curl',
  },
  {
    name: 'cli.md',
    title: 'Command line',
    summary: 'The ldp CLI: setup (namespaces, tokens, key-values, queues, databases), scripts, debugging',
  },
  {
    name: 'sql.md',
    title: 'SQL databases',
    summary: 'The SQL dialect, migrations, triggers and sending rows to subjects, key-values and search',
  },
  {
    name: 'search.md',
    title: 'Search collections',
    summary: 'Collection schemas, documents, query syntax, joins, vector and geo search',
  },
];

const INTRO_EXPORTED = `This skill was exported from LDP release {{version}} (by \`ldp skill export\`,
\`ldp-bun skill export\` or \`ldp_client::skill::export\`) and is split into files
so you only read what you need. This file explains LDP and tells you which
other file to read; they are all in this folder. After upgrading ldp, export
it to this folder again the same way to match the new release.

## Read the file you need`;

const PKG_ROOT = resolve(import.meta.dir, '..', '..');

function findBundledSkillDir(): string | null {
  const candidates = [
    join(PKG_ROOT, 'skill'),
    join(PKG_ROOT, '..', '..', 'ldp', 'crates', 'server', 'skill'),
  ];
  for (const dir of candidates) {
    if (existsSync(join(dir, 'SKILL.md'))) return dir;
  }
  return null;
}

/** Package version of this `ldp-bun` release (matches the bundled skill's release). */
export function bundledSkillVersion(): string {
  try {
    const pkg = JSON.parse(readFileSync(join(PKG_ROOT, 'package.json'), 'utf8')) as { version?: string };
    return pkg.version ?? '0.0.0';
  } catch {
    return '0.0.0';
  }
}

/** Return `true` when offline skill Markdown files are available locally. */
export function hasBundledSkill(): boolean {
  return findBundledSkillDir() !== null;
}

/** Write the bundled skill into `dir` offline (byte-for-byte identical to `ldp skill export`). */
export async function exportBundledSkill(dir: string): Promise<string[]> {
  const srcDir = findBundledSkillDir();
  if (!srcDir) {
    throw new Error(
      'bundled ldp skill files were not found in this ldp-bun installation; pass --sim, --url, or configure LDP_SEEDS',
    );
  }
  const version = bundledSkillVersion();
  const base = '.';
  const renderedFiles: Array<{ name: string; content: string }> = [];
  const indexEntries: Array<{ bytes: number; name: string; summary: string; title: string; url: string }> = [];

  for (const entry of BUNDLED_SKILL_FILES) {
    const raw = readFileSync(join(srcDir, entry.name), 'utf8');
    // Replace {{intro}} before {{version}} because INTRO_EXPORTED itself contains {{version}}.
    const rendered = raw
      .replaceAll('{{intro}}', INTRO_EXPORTED)
      .replaceAll('{{base}}', base)
      .replaceAll('{{version}}', version);
    renderedFiles.push({ name: entry.name, content: rendered });
    indexEntries.push({
      bytes: Buffer.byteLength(rendered, 'utf8'),
      name: entry.name,
      summary: entry.summary,
      title: entry.title,
      url: `./${entry.name}`,
    });
  }

  const index = {
    all: `${base}/all.md`,
    base,
    files: indexEntries,
    root: `${base}/SKILL.md`,
    version,
  };

  mkdirSync(dir, { recursive: true });
  const written: string[] = [];
  for (const f of renderedFiles) {
    const path = join(dir, f.name);
    await Bun.write(path, f.content);
    written.push(path);
  }
  const indexPath = join(dir, 'index.json');
  await Bun.write(indexPath, `${JSON.stringify(index, null, 2)}\n`);
  written.push(indexPath);
  return written;
}

/** A plain file name: nothing a server could use to write outside the folder. */
function safeName(name: string): boolean {
  return name.length > 0 && name.length <= 64 && !name.startsWith('.') && /^[A-Za-z0-9._-]+$/.test(name);
}

async function get(url: string): Promise<Response> {
  let res: Response;
  try {
    res = await fetch(url, { signal: AbortSignal.timeout(15_000) });
  } catch (e) {
    throw new Error(`cannot reach ldp at ${url}: ${(e as Error)?.message ?? e}`);
  }
  if (!res.ok) {
    const hint = res.status === 404 ? ' (is this the data port of an ldp node with the skill on it?)' : '';
    throw new Error(`${url}: HTTP ${res.status}${hint}`);
  }
  return res;
}

/** Write the skill served at `url` (a data-port URL) into `dir`; returns the paths written. */
export async function exportSkill(url: string, dir: string): Promise<string[]> {
  const base = `${url.trim().replace(/\/+$/, '')}/skill`;
  const names = (await (await get(`${base}/index.txt`)).text())
    .split('\n')
    .map((l) => l.trim())
    .filter(Boolean);
  if (names.length === 0) throw new Error(`${base}/index.txt lists no files`);
  const bad = names.find((n) => !safeName(n));
  if (bad !== undefined) throw new Error(`${base}/index.txt lists an unsafe file name '${bad}'`);
  const bodies = await Promise.all(names.map(async (n) => (await get(`${base}/${n}?export`)).arrayBuffer()));
  mkdirSync(dir, { recursive: true });
  const written: string[] = [];
  for (let i = 0; i < names.length; i++) {
    const path = join(dir, names[i]!);
    await Bun.write(path, bodies[i]!);
    written.push(path);
  }
  return written;
}

/** Write the skill of the node `client` is connected to into `dir`; returns the paths written. */
export async function exportSkillFrom(client: Client, dir: string): Promise<string[]> {
  const get = async (name: string): Promise<Uint8Array> => {
    const answer = await client.adminRequest('GET', `/skill/${name}`);
    if (answer.status !== 200) {
      const hint = answer.status === 404 ? ' (an older node: pass --url <data-port URL>)' : '';
      throw new Error(`the node answered ${answer.status} for skill/${name}${hint}`);
    }
    return answer.body;
  };
  const names = new TextDecoder()
    .decode(await get('index.txt'))
    .split('\n')
    .map((l) => l.trim())
    .filter(Boolean);
  if (names.length === 0) throw new Error("the node's skill index lists no files");
  const bad = names.find((n) => !safeName(n));
  if (bad !== undefined) throw new Error(`the node's skill index lists an unsafe file name '${bad}'`);
  const bodies = await Promise.all(names.map(get));
  mkdirSync(dir, { recursive: true });
  const written: string[] = [];
  for (let i = 0; i < names.length; i++) {
    const path = join(dir, names[i]!);
    await Bun.write(path, bodies[i]!);
    written.push(path);
  }
  return written;
}
