import { type Client, createClient } from '@aether-rt/client';
import { Role } from '@aether-rt/protocol';

export type RoleName = 'student' | 'tutor' | 'admin';

/** Who we are in which class. */
export interface Session {
  room: string;
  participantId: string;
  displayName: string;
  role: RoleName;
}

export const wireRole: Record<RoleName, Role> = {
  student: Role.STUDENT,
  tutor: Role.TEACHER,
  admin: Role.ADMIN,
};

const KEY = 'aether-session';

/** Per tab and kept across a reload, so a reload lands back in the class. */
export function loadSession(): Session | undefined {
  try {
    const s = JSON.parse(sessionStorage.getItem(KEY) ?? 'null') as Session | null;
    if (s?.room && s.participantId && s.displayName && s.role in wireRole) return s;
  } catch {
    // Not ours, or damaged: sign in again.
  }
  return undefined;
}

export function saveSession(session: Session | undefined): void {
  if (session) sessionStorage.setItem(KEY, JSON.stringify(session));
  else sessionStorage.removeItem(KEY);
}

/** Token lifetime asked for, in seconds; `?ttl=` shortens it to show an expiry in mid-class. */
const ttlSeconds = Number(new URLSearchParams(location.search).get('ttl')) || 3600;

/**
 * A client that signs in as `session`.
 *
 * `/v1/dev/mint` hands a token to anyone who asks. It exists only on a development server; a real
 * app would call its own sign-in here.
 */
export function createSessionClient(session: Session): Client {
  const scheme = location.protocol === 'https:' ? 'wss' : 'ws';
  return createClient({
    url: `${scheme}://${location.host}/v1/ws`,
    getToken: async ({ roomId }) => {
      const res = await fetch('/v1/dev/mint', {
        method: 'POST',
        signal: AbortSignal.timeout(10_000),
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          sub: session.participantId,
          name: session.displayName,
          role: session.role,
          rooms: [roomId],
          ttl_seconds: ttlSeconds,
        }),
      });
      // Malformed, signed out, or no longer allowed: asking again cannot help. Anything else may pass.
      if ([400, 401, 403].includes(res.status)) return null;
      if (!res.ok) throw new Error(`sign-in failed: ${res.status}`);
      const { token } = (await res.json()) as { token: string };
      return { token, expiresInSeconds: ttlSeconds };
    },
  });
}
