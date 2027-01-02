/** Stands in for react-native, which only runs on a phone: vitest.config.ts puts it in its place. */
export const Platform = { OS: 'ios' };

const listeners = new Set<(state: string) => void>();
export const AppState = {
  currentState: 'active' as string | null,
  addEventListener(_: 'change', fn: (state: string) => void): { remove(): void } {
    const listener = (state: string): void => fn(state);
    listeners.add(listener);
    return { remove: () => void listeners.delete(listener) };
  },
};

/** The phone changes the app's state, and tells whoever listens. */
export function move(state: string): void {
  AppState.currentState = state;
  for (const fn of [...listeners]) fn(state);
}
export const listening = (): number => listeners.size;
