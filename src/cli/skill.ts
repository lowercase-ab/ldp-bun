// `ldp-bun skill export [dir]`: write the agent skill (the Markdown that
// teaches a coding agent to use ldp) from a running node into a folder,
// without the `ldp` binary. The node serves it over the client protocol (the
// connection string in `LDP_SEEDS`) and, without sign-in, on its data port.
// The files match what `ldp skill export` writes for that node's release.

import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import type { Client } from '../client.ts';

/** The default folder, where Claude Code looks for project skills. */
export const DEFAULT_SKILL_DIR = '.claude/skills/ldp';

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
