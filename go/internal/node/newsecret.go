package node

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	"github.com/SamarthParnami/aether/go/internal/signin"
)

// NewSecretCommand is the first argument that makes aether-node print a new secret instead of serving.
const NewSecretCommand = "new-secret"

// newSecret makes a secret for one backend and prints it, once, with the entry that lets it in. It
// writes nothing else anywhere: the operator puts the entry in the list, and the secret in the
// backend's settings. The exit code is 2 for a mistake in the arguments.
func newSecret(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("aether-node "+NewSecretCommand, flag.ContinueOnError)
	fs.SetOutput(stderr)
	backend := fs.String("backend", "", "the backend's name, such as lesson-service (required)")
	roles := fs.String("roles", "student,tutor", "roles it may ask for, of student, tutor and admin")
	rooms := fs.String("rooms", "*", "ids of the rooms it may open; * for all")
	maxTTL := fs.Duration("max-ttl", time.Hour, "the longest token it may ask for, "+
		signin.MinTTL.String()+" to "+signin.MaxTTL.String())
	err := fs.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		return 2 // the flag package has said why
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(stderr, "aether-node %s: unexpected arguments: %q\n", NewSecretCommand, fs.Args())
		return 2
	}
	secret, entry, err := signin.NewEntry(signin.Entry{
		Backend: *backend, Roles: splitList(*roles), Rooms: splitList(*rooms),
		MaxTTLSeconds: int64(*maxTTL / time.Second),
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "aether-node %s:\n%s", NewSecretCommand, indent(err))
		return 2
	}
	line, err := json.Marshal(entry)
	if err == nil {
		_, err = fmt.Fprintf(stdout, "The secret, for the settings of %s. Nothing keeps it, so this is the only time you see it:\n\n"+
			"  %s\n\n"+
			"Its entry, for \"secrets\" in the list of every Aether server:\n\n"+
			"  %s\n", entry.Backend, secret, line)
	}
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "aether-node %s: %v\n", NewSecretCommand, err)
		return 1
	}
	return 0
}

// NewSigningKeyCommand is the first argument that makes aether-node print a new signing key.
const NewSigningKeyCommand = "new-signing-key"

// newSigningKey prints the entry of a new signing key. Unlike a secret's, it has to stay secret.
func newSigningKey(args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 {
		_, _ = fmt.Fprintf(stderr, "usage: aether-node %s\n", NewSigningKeyCommand)
		return 2
	}
	key := signin.NewKey(time.Now())
	line, err := json.Marshal(key)
	if err == nil {
		_, err = fmt.Fprintf(stdout, "A signing key, for \"keys\" in the key file of every Aether server. Keep it secret: whoever has it can sign\n"+
			"anybody in. Servers sign with it from %s on, but not before they have known it for a few\n"+
			"minutes. An only key signs at once.\n\n"+
			"  %s\n", key.SignFrom.Format(time.RFC3339), line)
	}
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "aether-node %s: %v\n", NewSigningKeyCommand, err)
		return 1
	}
	return 0
}
