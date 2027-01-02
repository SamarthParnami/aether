import { AetherProvider, PresenceProvider, RoomProvider } from '@aether-rt/react';
import { type ReactNode, useMemo, useState } from 'react';

import { Classroom } from './Classroom.js';
import {
  createSessionClient,
  loadSession,
  saveSession,
  type Session,
  wireRole,
} from './session.js';
import { SignIn } from './SignIn.js';

/** `?presence=60` announces every 60 seconds (20 to 120), to show what a longer interval does. */
const seconds = Number(new URLSearchParams(location.search).get('presence'));
const presence =
  Number.isInteger(seconds) && seconds >= 20 && seconds <= 120 ? { intervalSeconds: seconds } : {};

export function App(): ReactNode {
  const [session, setSession] = useState(loadSession);

  const change = (next: Session | undefined): void => {
    saveSession(next);
    setSession(next);
  };

  if (!session) return <SignIn onSignIn={change} />;
  return (
    <InClass
      key={`${session.room}/${session.participantId}/${session.role}`}
      session={session}
      onLeave={() => change(undefined)}
    />
  );
}

function InClass({ session, onLeave }: { session: Session; onLeave: () => void }): ReactNode {
  const client = useMemo(() => createSessionClient(session), [session]);
  const me = useMemo(
    () => ({
      participantId: session.participantId,
      displayName: session.displayName,
      role: wireRole[session.role],
    }),
    [session],
  );
  return (
    <AetherProvider client={client}>
      <RoomProvider roomId={session.room}>
        <PresenceProvider me={me} {...presence}>
          <Classroom session={session} onLeave={onLeave} />
        </PresenceProvider>
      </RoomProvider>
    </AetherProvider>
  );
}
