import { LdpError } from './errors.ts';

/**
 * `s` as one segment of an HTTP path. `.` and `..` are refused: `fetch`
 * resolves them, percent-encoded or not, so the request would reach another
 * resource (`…/consumers/../pause` pauses the whole queue).
 */
export function pathSegment(s: string): string {
  if (s === '.' || s === '..') {
    throw new LdpError(`'${s}' cannot be used as a name or id over HTTP; use the binary client (connect)`, 'invalid');
  }
  return encodeURIComponent(s);
}
