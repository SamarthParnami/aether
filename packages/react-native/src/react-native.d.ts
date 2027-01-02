/**
 * The two things that this package takes from React Native, so that the repo does not have to install
 * all of it for a type. The sample app type-checks and runs the package against the real one.
 */
declare module 'react-native' {
  export const AppState: {
    /** `active`, `inactive` (iOS, on the way), `background`, or something newer. */
    readonly currentState: string | null | undefined;
    addEventListener(type: 'change', listener: (state: string) => void): { remove(): void };
  };
  export const Platform: { readonly OS: string };
}
