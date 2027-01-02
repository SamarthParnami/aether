import { NackError, SignInRefusedError } from '@aether-rt/client';
import { NackReason, Role } from '@aether-rt/protocol';
import {
  type Participant,
  useAdminOverride,
  useCommit,
  useConnection,
  useCursors,
  useCursorSender,
  useHand,
  useMuted,
  useParticipants,
  useRaisedHands,
  useRoom,
  useRoomSelector,
  useSlide,
} from '@aether-rt/react';
import { type ComponentProps, type PointerEvent, type ReactNode, useEffect, useState } from 'react';

import { DECK_ID, SLIDES } from './deck.js';
import type { Session } from './session.js';

interface Props {
  session: Session;
  onLeave: () => void;
}

export function Classroom({ session, onLeave }: Props): ReactNode {
  const { status, error, pendingCommits } = useConnection();
  const [unsaved, setUnsaved] = useState(0); // as it was before a refusal emptied the queue
  if (status !== 'closed' && unsaved !== pendingCommits) setUnsaved(pendingCommits);
  const seq = useRoomSelector((room) => room.currentSeq());
  const clientId = useRoomSelector((room) => room.clientId());

  useConsoleHandle();

  // Before the first Join we know nothing about the class: a control that acts on what it shows would
  // overwrite the real state with a guess.
  const joined = status !== 'idle' && status !== 'connecting';

  if (status === 'closed') {
    return (
      <main className="notice" data-status={status}>
        <h1>You can’t join this class</h1>
        <p>
          {error instanceof SignInRefusedError
            ? 'Your sign-in was refused.'
            : error?.message.includes('PERMISSION_DENIED')
              ? 'Your account has no access to it.'
              : 'The server would not open it.'}
          {unsaved > 0 ? ' Your last change may not have been saved.' : null}
        </p>
        <button onClick={onLeave}>Choose another class</button>
      </main>
    );
  }
  return (
    // The data attributes are for tests and for support: two screens with one seq show one state.
    <div className="classroom" data-status={status} data-seq={String(seq)} data-client={clientId}>
      <Header session={session} onLeave={onLeave} joined={joined} />
      {joined ? <Lesson session={session} /> : null}
    </div>
  );
}

function Lesson({ session }: { session: Session }): ReactNode {
  return (
    <>
      <main>
        <Stage session={session} />
        {session.role === 'student' ? <StudentControls me={session.participantId} /> : null}
        {session.role === 'tutor' ? <SlideControls /> : null}
        {session.role === 'admin' ? <AdminControls /> : null}
      </main>
      <People session={session} />
    </>
  );
}

/** `aether` in the browser console, for debugging: inspect the room, or write to it by hand. */
function useConsoleHandle(): void {
  const room = useRoom();
  const [commit] = useCommit();
  useEffect(() => {
    const write = (key: string, value: unknown): Promise<void> =>
      commit({
        kind: {
          case: 'kvSet',
          value: { key, value: new TextEncoder().encode(JSON.stringify(value)) },
        },
      });
    Object.assign(window, { aether: { room, write, commit } });
    return () => void Reflect.deleteProperty(window, 'aether');
  }, [room, commit]);
}

const STATUS_TEXT = {
  idle: 'Joining…',
  connecting: 'Joining…',
  live: 'Live',
  frozen: 'Catching up…',
  reconnecting: 'Reconnecting…',
  closed: 'Closed',
} as const;

function Header({ session, onLeave, joined }: Props & { joined: boolean }): ReactNode {
  const { status, pendingCommits } = useConnection();
  const [muted] = useMuted(session.participantId);

  // A write that is not confirmed yet would be lost with the page.
  useEffect(() => {
    if (pendingCommits === 0) return;
    const warn = (e: BeforeUnloadEvent): void => e.preventDefault();
    window.addEventListener('beforeunload', warn);
    return () => window.removeEventListener('beforeunload', warn);
  }, [pendingCommits]);
  const leave = (): void => {
    if (pendingCommits === 0 || confirm('Your last change is not saved yet. Leave anyway?'))
      onLeave();
  };

  return (
    <header>
      <h1>{session.room}</h1>
      <span className={`pill ${status}`} role="status" data-testid="status">
        {STATUS_TEXT[status]}
      </span>
      {pendingCommits > 0 ? (
        <span className="pill" data-testid="saving">
          {status === 'live' ? 'Saving…' : 'Will be sent when you’re back'}
        </span>
      ) : null}
      <span className="spacer" />
      {joined ? (
        <span data-testid="my-mic">{muted ? 'You’re muted' : 'Your mic is on'}</span>
      ) : null}
      <strong>{session.displayName}</strong>
      <button onClick={leave}>Leave</button>
    </header>
  );
}

function Stage({ session }: { session: Session }): ReactNode {
  const [slide, , { pin }] = useSlide();
  const index = Math.min(slide?.slideIndex ?? 0, SLIDES.length - 1);
  const { move, hide } = useCursorSender(session.participantId);
  const points = session.role !== 'student';

  const onMove = (e: PointerEvent<HTMLElement>): void => {
    const box = e.currentTarget.getBoundingClientRect();
    move((e.clientX - box.left) / box.width, (e.clientY - box.top) / box.height, index);
  };
  return (
    <section
      className="stage"
      data-testid="slide"
      data-index={index}
      {...(points && { onPointerMove: onMove, onPointerLeave: hide })}
    >
      <h2>{SLIDES[index]?.title}</h2>
      <p>{SLIDES[index]?.body}</p>
      <footer>
        {index + 1} / {SLIDES.length}
        {pin ? <span className="pill pinned">Held by an admin{reason(pin.reason)}</span> : null}
      </footer>
      <Pointers slideIndex={index} />
    </section>
  );
}

function Pointers({ slideIndex }: { slideIndex: number }): ReactNode {
  const cursors = useCursors();
  const names = new Map(useParticipants().map((p) => [p.participantId, p.displayName]));
  return [...cursors.values()]
    .filter((c) => c.slideIndex === slideIndex)
    .map((c) => (
      <span
        key={c.participantId}
        className="pointer"
        data-testid="pointer"
        style={{ left: `${c.x * 100}%`, top: `${c.y * 100}%` }}
      >
        {names.get(c.participantId) ?? c.participantId}
      </span>
    ));
}

/**
 * A button that does nothing while its last write is on the way. Not `disabled` then: a browser takes
 * the focus off a disabled button, and whoever works with the keyboard would lose their place.
 */
function SaveButton({
  pending,
  onClick,
  ...rest
}: ComponentProps<'button'> & { pending: boolean; onClick: () => void }): ReactNode {
  return (
    <button {...rest} aria-disabled={pending} onClick={() => (pending ? undefined : onClick())} />
  );
}

function SlideControls(): ReactNode {
  const [slide, setSlide, { error, pin, pending }] = useSlide();
  // The ordinary slide, not the pinned one: a teacher keeps moving their own place under a pin.
  const mine = useRoomSelector((room) => room.getClassroom().slide)?.slideIndex ?? 0;
  const go = (slideIndex: number): void => void setSlide({ deckId: DECK_ID, slideIndex });
  return (
    <div className="controls">
      <SaveButton pending={pending} onClick={() => go(mine - 1)} disabled={mine <= 0}>
        Previous
      </SaveButton>
      <SaveButton
        className="primary"
        pending={pending}
        onClick={() => go(mine + 1)}
        disabled={slide !== undefined && mine >= SLIDES.length - 1}
      >
        Next
      </SaveButton>
      {pin ? <span>Your slide ({mine + 1}) shows when the admin releases it.</span> : null}
      <Failure error={error} />
    </div>
  );
}

function StudentControls({ me }: { me: string }): ReactNode {
  const [raised, setRaised, { error, pending }] = useHand(me);
  return (
    <div className="controls">
      <SaveButton className="primary" pending={pending} onClick={() => void setRaised(!raised)}>
        {raised ? 'Lower hand' : 'Raise hand'}
      </SaveButton>
      <Failure error={error} />
    </div>
  );
}

function AdminControls(): ReactNode {
  const { overrides, pinSlide, releaseSlide, error } = useAdminOverride();
  return (
    <div className="controls">
      <label>
        Hold everyone on slide{' '}
        <select
          value={overrides?.slide?.slideIndex ?? ''}
          onChange={(e) =>
            void (e.target.value === ''
              ? releaseSlide()
              : pinSlide({ deckId: DECK_ID, slideIndex: Number(e.target.value) }, ''))
          }
        >
          <option value="">Nobody is held</option>
          {SLIDES.map((s, i) => (
            <option key={s.title} value={i}>
              {i + 1}. {s.title}
            </option>
          ))}
        </select>
      </label>
      <Failure error={error} />
    </div>
  );
}

const ROLE_TEXT: Partial<Record<Role, string>> = {
  [Role.TEACHER]: 'Teacher',
  [Role.ADMIN]: 'Admin',
};

function People({ session }: { session: Session }): ReactNode {
  const people = useParticipants();
  const hands = useRaisedHands();
  const names = new Map(people.map((p) => [p.participantId, p.displayName]));
  return (
    <aside>
      {hands.length > 0 ? (
        <>
          <h2>Hands up</h2>
          <ol data-testid="hands">
            {hands.map((id) => (
              <RaisedHand
                key={id}
                id={id}
                name={names.get(id)}
                canLower={session.role !== 'student'}
              />
            ))}
          </ol>
        </>
      ) : null}
      <h2>In class ({people.length})</h2>
      <ul data-testid="people">
        {people.map((p) => (
          <Person key={p.participantId} person={p} viewer={session} />
        ))}
      </ul>
    </aside>
  );
}

function RaisedHand({
  id,
  name,
  canLower,
}: {
  id: string;
  /** Undefined while they are not in the room. */
  name: string | undefined;
  canLower: boolean;
}): ReactNode {
  const [, setRaised, { error }] = useHand(id);
  return (
    <li data-id={id}>
      ✋ {name ?? id} {name === undefined ? <small>(away)</small> : null}
      {canLower ? (
        <button aria-label={`Lower ${name ?? id}’s hand`} onClick={() => void setRaised(false)}>
          Lower
        </button>
      ) : null}
      <Failure error={error} />
    </li>
  );
}

function Person({ person, viewer }: { person: Participant; viewer: Session }): ReactNode {
  const { participantId: id } = person;
  const [muted, setMuted, { pin, error }] = useMuted(id);
  const admin = useAdminOverride();
  return (
    <li data-id={id} data-muted={muted}>
      <span>
        {person.displayName}
        {id === viewer.participantId ? ' (you)' : ''} <small>{ROLE_TEXT[person.role]}</small>
      </span>
      <span title={muted ? 'Muted' : 'Mic on'}>{muted ? '🔇' : '🎙️'}</span>
      {viewer.role === 'tutor' ? (
        <button
          aria-label={`${muted ? 'Unmute' : 'Mute'} ${person.displayName}`}
          onClick={() => void setMuted(!muted)}
          disabled={pin !== undefined}
        >
          {muted ? 'Unmute' : 'Mute'}
        </button>
      ) : null}
      {viewer.role === 'admin' ? (
        <button
          aria-label={`${pin ? 'Release' : 'Keep muted:'} ${person.displayName}`}
          onClick={() => void (pin ? admin.releaseMute(id) : admin.pinMute(id, true, ''))}
        >
          {pin ? 'Release' : 'Keep muted'}
        </button>
      ) : null}
      <Failure error={error ?? admin.error} />
    </li>
  );
}

function Failure({ error }: { error: Error | undefined }): ReactNode {
  if (!error) return null;
  const denied = error instanceof NackError && error.reason === NackReason.PERMISSION_DENIED;
  return (
    <span className="failure" role="alert">
      {denied ? 'You’re not allowed to do that.' : 'That didn’t go through. Please try again.'}
    </span>
  );
}

const reason = (text: string): string => (text ? `: ${text}` : '');
