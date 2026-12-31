/** Who joins which class where, from a link such as `yarn demo` prints. */
export interface Invitation {
  /** `host:port` of the demo or the test server. */
  host: string;
  room: string;
  name: string;
  role: string;
  /** How long each token lasts, in seconds. */
  ttl: number;
}

/** `http://10.0.2.2:5173/?room=demo&name=Tara&role=tutor`; undefined if it is no such link. */
export function readLink(link: string): Invitation | undefined {
  const [, host, query] = /^(?:http:\/\/)?([^/?]+)\/?\?(.+)$/.exec(link.trim()) ?? [];
  if (!host || !query) return undefined;
  const values = new Map(
    query.split('&').map((pair) => {
      const [key = '', value = ''] = pair.split('=');
      return [key, decode(value)] as const;
    }),
  );
  const room = values.get('room');
  const name = values.get('name');
  if (!room || !name) return undefined;
  return {
    host,
    room,
    name,
    role: values.get('role') ?? 'student',
    ttl: Number(values.get('ttl')) || 3600,
  };
}

function decode(value: string): string {
  try {
    return decodeURIComponent(value.replaceAll('+', ' '));
  } catch {
    return value; // a stray %
  }
}
