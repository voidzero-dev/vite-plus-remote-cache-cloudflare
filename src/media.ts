import { badRequest } from './errors.ts';

// A media type and its parameters, as a `Content-Type` header states them.
export function parameters(raw: string): { type: string; params: Map<string, string> } {
  const separator = raw.indexOf(';');
  const type = (separator === -1 ? raw : raw.slice(0, separator)).trim().toLowerCase();
  let rest = separator === -1 ? '' : raw.slice(separator);
  const params = new Map<string, string>();
  while (rest.length) {
    const match = /^;\s*([\w-]+)\s*=\s*(?:"((?:[^"\\\r\n]|\\[^\r\n])*)"|([^\s;]+))\s*/.exec(rest);
    if (!match) badRequest();
    const name = match[1]!.toLowerCase();
    if (params.has(name)) badRequest();
    params.set(name, match[2] !== undefined ? match[2].replace(/\\(.)/g, '$1') : match[3]!);
    rest = rest.slice(match[0].length);
  }
  return { type, params };
}
