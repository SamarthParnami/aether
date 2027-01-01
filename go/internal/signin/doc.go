// Package signin makes the tokens that apps connect with: it decides which backend is asking for one,
// and the most it may get.
//
// A backend proves itself with a secret that Aether made for it once. The server holds a list of those
// secrets (Entry, one per secret): a hash of each, never the secret, and its limits: the roles, the
// rooms and the longest token it may ask for. The list is a file that is read again while the server
// runs (Watched), so that a secret can be added, replaced or dropped without a restart:
//
//   - Two entries may carry the same backend: its old secret and its next one.
//   - An entry that is gone: the secret is refused, and the tokens it asked for run out by themselves.
//   - An entry marked "leaked": the secret and every token it asked for are refused, and the
//     connections opened with them are closed (gateway.Principal.Revoked). Leave such an entry in the
//     list until the longest of its tokens has ended: a server that starts later knows of the leak
//     only from there.
//
// An Adapter is the slot for the ways a backend can prove itself. Secrets is the first.
//
// Tokens answers the backend (PathToken) with a token for one user, signed with a key of Aether's own
// (Keys, another file that is read again), and checks that token when the user's app connects. Any
// server can check what any other has signed, without asking anybody.
package signin
