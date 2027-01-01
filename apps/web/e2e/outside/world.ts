/**
 * What the examples of the docs leave to the reader, such as `requireUser`: for the compiler here, and
 * for the one backend that a test runs, in `WORLD_JS`.
 */
export const WORLD_TYPES = `
import type { NativeClient } from '@aether-rt/react-native';
import type { ClientOptions } from '@aether-rt/client';
import type { Express, Request } from 'express';

interface User { id: string; name: string; teaches: boolean }

declare global {
  // a backend's
  const app: Express;
  const requireUser: (req: Request) => Promise<User>;
  const requireMember: (user: User, roomId: string) => Promise<void>;
  // an app's
  const api: { post: (path: string, body: object) => Promise<{ token: string; expiresInSeconds: number }> };
  const fetchToken: (roomId: string) => Promise<string | undefined>;
  const url: string;
  const getToken: ClientOptions['getToken'];
  const createClient: typeof import('@aether-rt/react-native').createClient;
  const client: NativeClient;
  const audioPlaying: boolean;
}
`;

/** Only what the examples take from it. The sample app in examples/phone compiles against the real one. */
export const REACT_NATIVE_TYPES = `
declare module 'react-native' {
  import type { FC, ReactNode } from 'react';
  export const View: FC<{ children?: ReactNode }>;
  export const Text: FC<{ children?: ReactNode }>;
  export const Button: FC<{ title: string; onPress: () => void }>;
}
`;

/** Who is signed in is in a cookie, and everybody is in every class except for Mallory. */
export const WORLD_JS = `
globalThis.requireUser = async (req) => {
  const name = /user=(\\w+)/.exec(req.headers.cookie ?? '')?.[1];
  if (!name) throw Object.assign(new Error('signed out'), { status: 401 });
  return { id: 'id-' + name, name, teaches: name === 'Tara' };
};
globalThis.requireMember = async (user) => {
  if (user.name === 'Mallory') throw Object.assign(new Error('not in this class'), { status: 403 });
};
`;
