# Releasing

**Nothing is deployed from this repo.** No workflow pushes an image, applies Terraform (`infra/` is
validate-only) or publishes a package. A release here is a tagged, green commit of `main`, together
with the artifacts anyone can build from it. Deploying one is a separate, manual decision for the
owner, made outside this repo.

There are no release tags yet. The first one is `v0.1.0`, cut when Phase 1's exit criterion holds:
the DST suite passes across thousands of seeds ([06-design-dst.md](../06-design-dst.md) §1). An item
marked **(#N)** comes with an open PR.

## Versioning

- **One version for the repo:** `vMAJOR.MINOR.PATCH` (SemVer), on a commit of `main`. The Go
  binary, the container image and the TS packages of a release all carry that version.
- **`0.x` until the wire protocol is declared stable.** In 0.x, a MINOR bump may change behaviour,
  but **never the wire format**: `buf breaking` holds the protobuf contract additive at every PR,
  whatever the version.
- **MAJOR (from 1.0)** is the only place a wire-breaking change could go, and the design avoids
  needing one. A new event type or field is additive: servers roll out first, then clients
  (CLAUDE.md, "Where to change what").
- **PATCH** is for fixes only, with no new events, RPCs or config keys.
- The Go module is `github.com/SamarthParnami/aether/go`, in a subdirectory. If it is ever
  consumed as a library, its tags must be `go/vX.Y.Z`. Today nothing imports it, so the repo tag
  is enough.

## Before you tag

1. `main` is green on the commit: all four required checks (`proto`, `go`, `ts`, `pr-title`),
   and also `chaos-smoke`, the last `nightly-dst` (#117) and the last flaky sweep.
2. **`buf breaking` against the last release, not only against main:**
   ```bash
   buf breaking --against '.git#tag=v0.1.0'     # the previous release tag
   ```
   CI checks each PR against `main`. This check also catches a chain of PRs that was additive
   step by step but adds up to a break, for example a field added and then removed again.
3. Run the whole suite once more on that exact commit: `task test:all`
   (`GOFLAGS=-p=2 nice -n 10` on a shared machine).
4. Write the changelog (below) and review it.

## Tag

Only the owner tags. A tag is a release, and it must never be moved (no force-push, ever). No
ruleset guards tags today, so this is a rule for people, not a check.

```bash
git switch main && git pull --ff-only
git tag -a v0.1.0 -m "aether v0.1.0"      # annotated; the message can be the changelog
git push origin v0.1.0
```

A bad release is fixed with a new PATCH tag, never by moving or deleting the old one.

## Changelog from Conventional Commits

Every PR is squash-merged with a Conventional-Commit title (CI's `pr-title` check), so the first
line of every commit on `main` is already a changelog entry. Group them by type:

```bash
prev=v0.1.0                                  # the last release tag; leave it empty for v0.1.0
range=${prev:+$prev..}HEAD                   # v0.1.0: all of history, the first commit included
for t in feat fix perf refactor build revert test ci chore docs; do
  lines=$(git log --format='- %s (%h)' "$range" | grep -E "^- $t(\(|:|!)" || true)
  [ -n "$lines" ] && printf '\n### %s\n%s\n' "$t" "$lines"
done
git log --format='- %s (%h)' "$range" |
  grep -vE '^- (feat|fix|perf|refactor|build|revert|test|ci|chore|docs)(\(|:|!)' || true   # other: review by hand
git log --format='%s%n%b' "$range" | grep -E '^[a-z]+(\(.+\))?!:|BREAKING CHANGE' || true   # must be empty in 0.x for the wire
```

Put `feat` and `fix` first, and link the PR numbers that GitHub appends to each title (`(#62)`).
Call out any config or environment-variable change (`AETHER_*`) under its own heading, because an
operator needs those even when the code change is small.

## The aether-node image

`aether-node` is the one service binary: gateway and owner in one process. Its image is a static
binary on distroless, running as nonroot, built from the **repo root**, because code generation
needs `proto/` and `buf.yaml`:

```bash
task node:image                                           # aether-node:dev
docker build -f go/cmd/aether-node/Dockerfile --build-arg VERSION=v0.1.0 -t aether-node:v0.1.0 .
```

- `--build-arg VERSION` stamps `buildinfo.Version`. A plain `go build` can do the same with
  `-ldflags "-X github.com/SamarthParnami/aether/go/internal/buildinfo.Version=v0.1.0"`.
  Unstamped builds report `0.0.0-dev`.
- The image generates its own protobuf code, with local plugins, so it needs no BSR access. Its
  `ARG PROTOC_GEN_GO_VERSION` / `PROTOC_GEN_CONNECT_GO_VERSION` must equal the pins in
  `buf.gen.yaml`: move them together.
- The chaos build (`task node:chaos`, `-tags chaos`) has test-only hooks under `/chaos/*`. **Never
  tag or ship it.**
- No workflow pushes the image to a registry. Pushing one is a deploy step, and deploys are
  outside this repo.

## TS packages

The packages build ESM and CommonJS (`yarn verify:dual-build`, CLAUDE.md). They are not published
to npm. If they ever are, bump each `package.json` version to the release version in the release PR
before you tag, and check that `packages/protocol` regenerates from the tagged `proto/`.
