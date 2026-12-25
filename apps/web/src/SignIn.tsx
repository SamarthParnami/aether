import { type ReactNode, useState } from 'react';

import type { RoleName, Session } from './session.js';

const ROLES: { value: RoleName; label: string }[] = [
  { value: 'student', label: 'Student' },
  { value: 'tutor', label: 'Teacher' },
  { value: 'admin', label: 'Admin' },
];

// The server refuses a token with a longer id (128 and 256 bytes), or with a space in the room's.
// A character is at most 4 bytes.
const ROOM_CHARS = 32;
const PERSON_CHARS = 64;

/** The same name in the same class is the same person, so two tabs can be one participant. */
export const toId = (name: string, maxChars = PERSON_CHARS): string => {
  const words = name
    .normalize('NFC')
    .toLowerCase()
    .replace(/[^\p{L}\p{M}\p{N}]+/gu, '-')
    .replace(/^-/, '');
  return shorten(words, maxChars).replace(/-$/, '');
};

const shorten = (text: string, maxChars: number): string => [...text].slice(0, maxChars).join('');

export function SignIn({ onSignIn }: { onSignIn: (session: Session) => void }): ReactNode {
  const params = new URLSearchParams(location.search);
  const [name, setName] = useState(params.get('name') ?? '');
  const [room, setRoom] = useState(params.get('room') ?? 'demo');
  const [role, setRole] = useState<RoleName>(
    ROLES.find((r) => r.value === params.get('role'))?.value ?? 'student',
  );
  const participantId = toId(name);
  const roomId = toId(room, ROOM_CHARS);

  return (
    <main className="sign-in">
      <form
        onSubmit={(e) => {
          e.preventDefault();
          if (participantId && roomId)
            onSignIn({
              room: roomId,
              participantId,
              displayName: shorten(name.trim(), PERSON_CHARS),
              role,
            });
        }}
      >
        <h1>Join a class</h1>
        <label>
          Your name
          <input value={name} onChange={(e) => setName(e.target.value)} required autoFocus />
        </label>
        <label>
          Class
          <input value={room} onChange={(e) => setRoom(e.target.value)} required />
        </label>
        <fieldset>
          <legend>Join as</legend>
          {ROLES.map(({ value, label }) => (
            <label key={value}>
              <input
                type="radio"
                name="role"
                checked={role === value}
                onChange={() => setRole(value)}
              />
              {label}
            </label>
          ))}
        </fieldset>
        <button type="submit" className="primary" disabled={!participantId || !roomId}>
          Join
        </button>
      </form>
    </main>
  );
}
