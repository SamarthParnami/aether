import {
  AetherProvider,
  createClient,
  jsonCodec,
  type NativeClient,
  PresenceProvider,
  Role,
  RoomProvider,
  useCommit,
  useConnection,
  useHand,
  useParticipants,
  useRaisedHands,
  useRoom,
  useRoomSelector,
  useSlide,
} from '@aether-rt/react-native';
import { type ReactNode, useMemo, useRef, useState } from 'react';
import { Alert, Button, Platform, StyleSheet, Switch, Text, TextInput, View } from 'react-native';

import { type Invitation, readLink } from './link';

// A small class: join, page through slides, raise a hand, see who is here. The test flows find things
// by the texts below.

/** What an Android emulator calls the machine it runs on; the iOS simulator shares its network. */
const MACHINE = Platform.OS === 'android' ? '10.0.2.2' : '127.0.0.1';
const ROLES: Record<string, Role> = {
  student: Role.STUDENT,
  tutor: Role.TEACHER,
  admin: Role.ADMIN,
};

export default function App(): ReactNode {
  const [me, setMe] = useState<Invitation>();
  return (
    <View style={styles.page}>
      {me ? <InClass me={me} onLeave={() => setMe(undefined)} /> : <Join onJoin={setMe} />}
    </View>
  );
}

function Join({ onJoin }: { onJoin: (me: Invitation) => void }): ReactNode {
  const [link, setLink] = useState('');
  const join = (to: string): void => {
    const me = readLink(to || `${MACHINE}:5173/?room=demo&name=Sam&role=student`);
    if (me) onJoin(me);
  };
  return (
    <>
      <Text style={styles.title}>Join a class</Text>
      <TextInput
        testID="link"
        style={styles.input}
        placeholder="Paste a class link"
        value={link}
        onChangeText={setLink}
        // Its own text, not `link`: on a slow phone the last letters may not be rendered yet.
        onSubmitEditing={({ nativeEvent }) => join(nativeEvent.text)}
        autoCapitalize="none"
        autoCorrect={false}
        spellCheck={false}
        keyboardType="url"
      />
      <Button title="Join" onPress={() => join(link)} />
    </>
  );
}

/** The development server gives a token to anyone who asks; a real app asks its own backend. */
function clientFor({ host, name, role, ttl }: Invitation): NativeClient {
  return createClient({
    url: `ws://${host}/v1/ws`,
    getToken: async ({ roomId }) => {
      const giveUp = new AbortController();
      const timer = setTimeout(() => giveUp.abort(), 8000);
      try {
        const res = await fetch(`http://${host}/v1/dev/mint`, {
          method: 'POST',
          signal: giveUp.signal,
          body: JSON.stringify({ sub: idOf(name), name, role, rooms: [roomId], ttl_seconds: ttl }),
        });
        if ([400, 401, 403].includes(res.status)) return null;
        if (!res.ok) throw new Error(`sign-in failed: ${res.status}`);
        const { token } = (await res.json()) as { token: string };
        return { token, expiresInSeconds: ttl };
      } finally {
        clearTimeout(timer);
      }
    },
  });
}
const idOf = (name: string): string => name.toLowerCase();

function InClass({ me, onLeave }: { me: Invitation; onLeave: () => void }): ReactNode {
  // Here the link names the server. An app that knows its server makes one client, outside the components.
  const client = useMemo(() => clientFor(me), [me]);
  const person = useMemo(
    () => ({
      participantId: idOf(me.name),
      displayName: me.name,
      role: ROLES[me.role] ?? Role.STUDENT,
    }),
    [me],
  );
  return (
    <AetherProvider client={client}>
      <RoomProvider roomId={me.room}>
        <PresenceProvider me={person}>
          <Connection />
          <Slides />
          <People id={person.participantId} />
          <Writes prefix={person.participantId} />
          <Audio client={client} />
          <Leave onLeave={onLeave} />
        </PresenceProvider>
      </RoomProvider>
    </AetherProvider>
  );
}

/** Leaving loses the writes that have not been sent yet, so ask first if there are any. */
function Leave({ onLeave }: { onLeave: () => void }): ReactNode {
  const { pendingCommits } = useConnection();
  const leave = (): void => {
    if (pendingCommits === 0) return onLeave();
    Alert.alert('Leave the class?', 'Your last changes are not saved yet.', [
      { text: 'Stay', style: 'cancel' },
      { text: 'Leave', style: 'destructive', onPress: onLeave },
    ]);
  };
  return <Button title="Leave" onPress={leave} />;
}

function Connection(): ReactNode {
  const { status, pendingCommits, error } = useConnection();
  // Two screens with the same position show the same state.
  const position = useRoomSelector((room) => String(room.currentSeq()));
  return (
    <>
      <Text style={styles.title}>Status: {status}</Text>
      <Text>Position: {position}</Text>
      <Text>{pendingCommits > 0 ? 'Saving…' : 'All saved'}</Text>
      {error ? <Text>Closed: {error.name}</Text> : null}
    </>
  );
}

function Slides(): ReactNode {
  const [slide, setSlide, { pending, error }] = useSlide();
  const index = slide?.slideIndex ?? 0;
  // Offline, Next goes on from the slide asked for last, not from the one that is shown.
  const asked = useRef(0);
  const go = (by: number): void => {
    asked.current = Math.max(0, (pending ? asked.current : index) + by);
    void setSlide({ deckId: 'demo', slideIndex: asked.current });
  };
  return (
    <>
      <Text style={styles.title}>Slide {index + 1}</Text>
      <View style={styles.row}>
        <Button title="Previous" onPress={() => go(-1)} />
        <Button title="Next" onPress={() => go(1)} />
      </View>
      {error ? <Text>Not saved: {error.message}</Text> : null}
    </>
  );
}

function People({ id }: { id: string }): ReactNode {
  const people = useParticipants();
  const hands = useRaisedHands();
  const [raised, setRaised, { error }] = useHand(id);
  return (
    <>
      <Text>People: {people.map((p) => p.displayName).join(', ')}</Text>
      <Text>Hands: {hands.join(', ') || 'none'}</Text>
      <Button
        title={raised ? 'Lower hand' : 'Raise hand'}
        onPress={() => void setRaised(!raised)}
      />
      {error ? <Text>Not saved: {error.message}</Text> : null}
    </>
  );
}

const BURST = 50;

/** Fifty writes, one every 100 ms, each under a key of its own. For the tests. */
function Writes({ prefix }: { prefix: string }): ReactNode {
  const room = useRoom();
  const [commit] = useCommit();
  const next = useRef(1);
  const [ended, setEnded] = useState({ confirmed: 0, failed: 0 });
  const write = async (): Promise<void> => {
    const from = next.current;
    next.current += BURST;
    for (let n = from; n < from + BURST && room.status() !== 'closed'; n++) {
      const value = jsonCodec.encode(n);
      commit({ kind: { case: 'kvSet', value: { key: `${prefix}/${n}`, value } } }).then(
        () => setEnded((e) => ({ ...e, confirmed: e.confirmed + 1 })),
        () => setEnded((e) => ({ ...e, failed: e.failed + 1 })),
      );
      await new Promise<void>((done) => setTimeout(() => done(), 100));
    }
  };
  return (
    <>
      <Text>
        Writes: {ended.confirmed} confirmed, {ended.failed} failed
      </Text>
      <Button title={`Write ${BURST}`} onPress={() => void write()} />
    </>
  );
}

function Audio({ client }: { client: NativeClient }): ReactNode {
  const [on, setOn] = useState(false);
  const change = (next: boolean): void => {
    setOn(next);
    client.setBackground(next ? 'stay' : 'close');
  };
  return (
    <View style={styles.row}>
      <Text>Class audio: {on ? 'on' : 'off'}</Text>
      <Switch testID="audio" value={on} onValueChange={change} />
    </View>
  );
}

const styles = StyleSheet.create({
  page: { flex: 1, padding: 24, paddingTop: 72, gap: 12, backgroundColor: 'white' },
  title: { fontSize: 22, fontWeight: '600' },
  input: { borderWidth: 1, borderColor: '#888', borderRadius: 6, padding: 10 },
  row: { flexDirection: 'row', alignItems: 'center', gap: 16 },
});
