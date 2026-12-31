/**
 * @aether-rt/react — React hooks over the Aether SDK.
 *
 * `<RoomProvider>` owns one Room for as long as it is mounted; the hooks read it through
 * `useSyncExternalStore`. The two QoS tiers stay visible: `useRoomState`/`useCommit` are durable
 * (ordered, and in the log once confirmed), `useBroadcast`/`useEphemeral` are lossy. See the package README.
 */
export * from './classroom.js';
export * from './codecs.js';
export { type CommitState, type EventInit, useCommit } from './commit.js';
export * from './cursors.js';
export * from './ephemeral.js';
export { type Participant, PresenceProvider, useParticipants } from './presence.js';
export {
  AetherProvider,
  type Connection,
  RoomProvider,
  type RoomProviderProps,
  useConnection,
  useRoom,
  useRoomSelector,
} from './provider.js';
export * from './state.js';
