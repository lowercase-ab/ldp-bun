// TLS for the client protocol.
//
// A connection string ends in `?pin=` and the fingerprint (base64url SHA-256)
// of the cluster's root certificate. The first connection to a cluster asks a
// node for its certificate chain without trusting it and sends nothing; the
// root whose fingerprint matches the pin then becomes the only certificate
// authority every connection trusts, for the name `cluster.ldp` (nodes move
// between addresses, so certificates name the cluster, not a host).
//
// TLS 1.3 with X25519MLKEM768 (hybrid post-quantum key exchange) only.

import { createHash } from 'node:crypto';
import nodeTls from 'node:tls';

/** The name in every node certificate. */
export const SERVER_NAME = 'cluster.ldp';
/** The only key exchange a node accepts. */
export const KEY_EXCHANGE = 'X25519MLKEM768';

export const NO_PIN =
  'the connection string names no cluster (its ?pin= is missing): copy the connection string from the web interface';

/**
 * Split a connection string's `?pin=…` off its last address:
 * `['a:7423', 'b:7423?pin=XYZ']` gives `{ seeds: ['a:7423', 'b:7423'], pin: 'XYZ' }`.
 */
export function splitPin(seeds: readonly string[]): { seeds: string[]; pin: string | undefined } {
  const out: string[] = [];
  let pin: string | undefined;
  for (const seed of seeds) {
    const q = seed.indexOf('?');
    const addr = (q < 0 ? seed : seed.slice(0, q)).trim();
    if (q >= 0) {
      for (const param of seed.slice(q + 1).split('&')) {
        if (!param) continue;
        const eq = param.indexOf('=');
        const key = eq < 0 ? param : param.slice(0, eq);
        const value = eq < 0 ? '' : param.slice(eq + 1);
        if (key === 'pin') {
          if (!value) throw new Error("connection string option 'pin=' is empty");
          if (pin !== undefined && pin !== value) {
            throw new Error('connection string carries different pin= values');
          }
          pin = value;
        } else {
          throw new Error(`unknown connection string option '${param}' (known: pin=)`);
        }
      }
    }
    if (addr) out.push(addr);
  }
  return { seeds: out, pin };
}

/** base64url (no padding) of a certificate's SHA-256. */
export function fingerprint(der: Uint8Array): string {
  return createHash('sha256').update(der).digest('base64url');
}

function pem(der: Uint8Array): string {
  const b64 = Buffer.from(der).toString('base64');
  return `-----BEGIN CERTIFICATE-----\n${b64.match(/.{1,64}/g)!.join('\n')}\n-----END CERTIFICATE-----\n`;
}

const MAX_CACHED_ROOTS = 64;
const resolvedRoots = new Map<string, string>();
const inflightRoots = new Map<string, Promise<string>>();

/**
 * The PEM of the root certificate with fingerprint `pin`, as the node at
 * `host:port` presents it in its chain (resolved roots cached per pin;
 * in-flight probes keyed per endpoint so one dead seed never poisons another).
 */
export function rootFor(hostname: string, port: number, pin: string, timeoutMs: number): Promise<string> {
  const cached = resolvedRoots.get(pin);
  if (cached !== undefined) {
    resolvedRoots.delete(pin);
    resolvedRoots.set(pin, cached);
    return Promise.resolve(cached);
  }
  const key = `${hostname}\0${port}\0${pin}`;
  const inflight = inflightRoots.get(key);
  if (inflight) return inflight;
  const p = new Promise<string>((resolve, reject) => {
    let settled = false;
    const done = (err: Error | null, certPem?: string) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.destroy();
      if (err) reject(err);
      else resolve(certPem!);
    };
    const socket = nodeTls.connect({
      host: hostname,
      port,
      servername: SERVER_NAME,
      // Only to read the chain: nothing is sent on this connection.
      rejectUnauthorized: false,
      minVersion: 'TLSv1.3',
      ecdhCurve: KEY_EXCHANGE,
    });
    const timer = setTimeout(() => done(new Error('timed out')), Math.max(1, timeoutMs));
    socket.once('secureConnect', () => {
      let cert = socket.getPeerCertificate(true) as nodeTls.DetailedPeerCertificate | undefined;
      const seen = new Set<string>();
      while (cert?.raw && !seen.has(cert.fingerprint256)) {
        seen.add(cert.fingerprint256);
        if (fingerprint(cert.raw) === pin) {
          done(null, pem(cert.raw));
          return;
        }
        cert = cert.issuerCertificate;
      }
      done(new Error("the node's certificate is not from the cluster the connection string names (its pin= differs)"));
    });
    socket.once('error', (e) => done(e instanceof Error ? e : new Error(String(e))));
    socket.once('close', () => done(new Error('closed during the TLS handshake')));
  }).then((certPem) => {
    resolvedRoots.delete(pin);
    if (resolvedRoots.size >= MAX_CACHED_ROOTS) {
      const oldest = resolvedRoots.keys().next().value;
      if (oldest !== undefined) resolvedRoots.delete(oldest);
    }
    resolvedRoots.set(pin, certPem);
    return certPem;
  });
  inflightRoots.set(key, p);
  const cleanup = () => {
    if (inflightRoots.get(key) === p) inflightRoots.delete(key);
  };
  p.then(cleanup, cleanup);
  return p;
}
