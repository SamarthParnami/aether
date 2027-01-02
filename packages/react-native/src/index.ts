/**
 * @aether-rt/react-native — the Aether SDK for React Native 0.88 and later.
 *
 * The hooks and everything else of `@aether-rt/react` and `@aether-rt/client`, with a `createClient`
 * that knows about the background. Plain JavaScript: there is no native module to build.
 */
export { type BackgroundMode } from './background.js';
export { createClient, type NativeClient, type NativeClientOptions } from './client.js';
export * from '@aether-rt/client';
export { NackReason, Role } from '@aether-rt/protocol';
export * from '@aether-rt/react';
