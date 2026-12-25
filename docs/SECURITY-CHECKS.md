# Security and dependency checks

[`security.yml`](../.github/workflows/security.yml) runs on every PR, on every push to `main` and
every Monday. [`dependabot.yml`](../.github/dependabot.yml) opens grouped update PRs every Monday.
**None of these checks is required**: the `main` ruleset requires only `proto`, `go`, `ts` and
`pr-title`. A red security check is something to read before merging. It does not block the merge
on its own.

## A new advisory can turn every open PR red at once

govulncheck, npm audit and CodeQL check the whole tree, not the PR's diff. So when an advisory is
published against a dependency already on `main`, every open PR goes red on the same day, whatever
it changes. In that case:

- The PR in front of you did not cause it, and it can still merge.
- Fix it once, in its own PR: bump the dependency. If no fixed version can be used, add an accepted
  exception to `security.yml`, with why it is not reachable and the event that lets you drop it.
  See the `tar` and `tinypool` notes there for the format.

## Run each check locally

Generate the protobuf code first (`task proto:gen`): govulncheck and the Go build need it.

| check | locally |
|---|---|
| govulncheck | `go install golang.org/x/vuln/cmd/govulncheck@v1.11.0`, then `cd go && govulncheck ./...` (and in `test/chaos` if it has a `go.mod`) |
| npm audit | `yarn npm audit --all --recursive --severity high` plus the `--exclude` / `--ignore` flags from `security.yml` |
| gitleaks | install [gitleaks 8.30.1](https://github.com/gitleaks/gitleaks/releases/tag/v8.30.1), then `gitleaks git --redact --verbose --log-opts="--remerge-diff origin/main..HEAD" .` (your branch) or `--log-opts="--remerge-diff --full-history --all"` (all history) |
| dependency-review | CI only. It needs the repository's dependency graph, which is off: the job warns and passes until an owner turns it on (Settings → Advanced Security → Dependency graph) |
| CodeQL | CI only. Results are under Security → Code scanning |

`--remerge-diff` matters. Plain `git log -p` shows no diff for a merge commit, so a secret added
while resolving a merge would never be scanned. Every PR here merges `main`.

## A gitleaks finding

1. **If it is a real secret, rotate or revoke it first**, at whoever issued it, before anything
   else. The repository is public and history is never rewritten (no force-push), so the secret
   stays readable in git for good. Rotating it is the only fix.
2. Then make the finding go away. Add its fingerprint (the `Fingerprint:` line of the finding,
   `<commit>:<file>:<rule>:<line>`) to `.gitleaksignore` at the repo root, with a comment above it
   that says what it was and that it is dead:
   ```
   # test fixture, never a real token (PR #123)
   0123456789abcdef0123456789abcdef01234567:go/internal/x/x_test.go:github-pat:12
   ```
   Do the same for a false positive, saying why it is one. Prefer an obviously fake value in new
   test fixtures (`AKIAIOSFODNN7EXAMPLE`, `example.com`), which gitleaks already allows.

## Dependabot

- Every Monday 03:17 UTC: Go (`/go`), npm (the root Yarn lockfile), Terraform providers
  (`infra/terraform`) and GitHub Actions. Minor and patch updates come grouped, with
  Conventional-Commit titles.
- **It never updates** `connectrpc.com/connect`, `google.golang.org/protobuf` or
  `@bufbuild/protobuf`. `buf.gen.yaml` pins a generator to each, and a pin and its runtime move
  together, by hand, in one PR.
- Dependabot *security* updates are a repo setting, off today. Until an owner turns them on,
  govulncheck and npm audit are what catch a new advisory.
