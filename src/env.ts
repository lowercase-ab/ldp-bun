// Runtime environment detection so one package serves Bun servers (native TCP
// + HTTP) and browser/client bundles (HTTP only, with a clear guard if TCP is
// attempted from client code).

import { EnvironmentError } from './errors.ts';

/** Minimum Bun version targeted by `ldp-bun` (Bun 1.4+). */
export const MIN_BUN_VERSION = '1.4.0';

const g = globalThis as unknown as {
  Bun?: {
    version?: string;
    connect?: unknown;
    semver?: { satisfies(version: string, range: string): boolean };
  };
  window?: unknown;
  document?: unknown;
};

/** True when running inside a Bun server runtime with native TCP sockets (`Bun.connect`). */
export const isBun: boolean = typeof g.Bun === 'object' && g.Bun !== null && typeof g.Bun.connect === 'function';

/** True when running in a browser / client-side DOM or WebWorker environment (not Bun server). */
export const isBrowser: boolean = !isBun && (typeof g.window !== 'undefined' || typeof g.document !== 'undefined');

/** Running Bun version string, or `null` outside Bun. */
export const bunVersion: string | null = isBun && typeof g.Bun?.version === 'string' ? g.Bun.version : null;

/** True when running on Bun >= `MIN_BUN_VERSION` (1.4.0). */
export function isSupportedBunVersion(): boolean {
  if (!isBun || !bunVersion) return false;
  if (typeof g.Bun?.semver?.satisfies === 'function') {
    return g.Bun.semver.satisfies(bunVersion, `>=${MIN_BUN_VERSION}`);
  }
  return false;
}

/**
 * Verify we are on a Bun server runtime before opening native TCP sockets.
 * Throws `EnvironmentError` in browsers or non-Bun runtimes so mistakes fail
 * loudly with actionable guidance instead of a cryptic `Bun is not defined`.
 */
export function assertBunRuntime(): void {
  if (!isBun) {
    if (isBrowser) {
      throw new EnvironmentError(
        'ldp binary TCP connections require a Bun server runtime (>= 1.4); in browser/client code use connectHttp() instead',
      );
    }
    throw new EnvironmentError(
      'ldp-bun binary TCP connections require Bun >= 1.4; use the Tier-2 TypeScript client (ldp/ts) for Node or connectHttp() over HTTP',
    );
  }
}

/** High-resolution monotonic clock in milliseconds (immune to wall-clock jumps on Bun). */
export function nowMs(): number {
  return isBun ? Bun.nanoseconds() / 1_000_000 : performance.now();
}

/** Native sleep on Bun (`Bun.sleep`), falling back to `setTimeout` in browsers. */
export function sleepMs(ms: number): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  if (isBun) return Bun.sleep(ms);
  return new Promise((resolve) => setTimeout(resolve, ms));
}
