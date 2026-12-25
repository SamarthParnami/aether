import { type ReactNode, useState } from 'react';

import type { RoleName, Session } from './session.js';

const ROLES: { value: RoleName; label: string }[] = [
  { value: 'student', label: 'Student' },
  { value: 'tutor', label: 'Teacher' },
  { value: 'admin', label: 'Admin' },
];

/** The same name in the same class is the same person, so two tabs can be one participant. */
export const toId = (name: string): string =>
  name
    .normalize('NFC')
    .trim()
    .toLowerCase()
    .replace(/[^\p{L}\p{M}\p{N}]+/gu, '-')
    .replace(/^-|-$/g, '');

export function SignIn({ onSignIn }: { onSignIn: (session: Session) => void }): ReactNode {
  const params = new URLSearchParams(location.search);
  const [name, setName] = useState(params.get('name') ?? '');
  const [room, setRoom] = useState(params.get('room') ?? 'demo');
  const [role, setRole] = useState<RoleName>(
    ROLES.find((r) => r.value === params.get('role'))?.value ?? 'student',
  );
  const participantId = toId(name);

  return (
    <main className="sign-in">
      <form
        onSubmit={(e) => {
          e.preventDefault();
          if (participantId && room.trim())
            onSignIn({ room: room.trim(), participantId, displayName: name.trim(), role });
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
        <button type="submit" className="primary" disabled={!participantId}>
          Join
        </button>
      </form>
    </main>
  );
}
