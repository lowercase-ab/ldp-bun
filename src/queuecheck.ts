// Startup checks the built-in actors and workflows make on the queues they
// need: a missing queue, or one with the wrong settings, would otherwise fail
// silently (wakes never arrive, or commands are dropped).

import type { Client } from './client.ts';
import { LdpError } from './errors.ts';

/** Whether subject pattern `pattern` matches every subject `wanted` (also a pattern) matches. */
export function patternCovers(pattern: string, wanted: string): boolean {
  const p = pattern.split('.');
  const w = wanted.split('.');
  for (let i = 0; i < p.length; i++) {
    if (p[i] === '>') return i < w.length;
    const wt = w[i];
    if (wt === undefined || wt === '>') return false;
    if (p[i] !== '*' && (p[i] !== wt || wt === '*')) return false;
  }
  return p.length === w.length;
}

/** Throws unless queue `name` exists, collects `subjects`, and has `latestPerSubject` as given. */
export async function checkQueueFor(
  client: Client,
  name: string,
  subjects: string,
  latestPerSubject: boolean,
  what: string,
): Promise<void> {
  const create = `ldp admin queue create ${name} -n ${client.namespace} --subjects '${subjects}'${latestPerSubject ? ' --latest-per-subject' : ''}`;
  const q = (await client.listQueues()).find((x) => x.name === name);
  if (!q) throw new LdpError(`${what} need queue '${name}', which does not exist: \`${create}\``, 'invalid');
  if (!q.subjects.some((s) => patternCovers(s, subjects))) {
    throw new LdpError(
      `${what} need queue '${name}' to collect '${subjects}', but it collects ${JSON.stringify(q.subjects)}: \`${create}\``,
      'invalid',
    );
  }
  if (q.latestPerSubject !== latestPerSubject) {
    const why = latestPerSubject
      ? 'must keep only the latest message per subject (latestPerSubject)'
      : 'must keep every message (not latestPerSubject, which would drop commands)';
    throw new LdpError(`${what}: queue '${name}' ${why}; recreate it: \`${create}\``, 'invalid');
  }
}
