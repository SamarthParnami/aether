# Releasing the SDK

The SDK's packages (`protocol`, `client`, `react`, `react-native` and `server` on npm, and `aether-rt` on
PyPI) have one version number, and go out together. `packages/media` is not published. Aether's own server is not part of this.

**Nothing is published yet, and nothing can be:** the release workflow does nothing until the repository
variable `SDK_RELEASES` is `on`, and npm does not know it yet.

## How a release goes

1. Pull request titles say what a change is (`feat(client): …`, `fix(react): …`). From them, release-please
   keeps **one pull request open** with the next version and its changelog
   (`packages/CHANGELOG.md`). Only changes to something in `packages/` count.
2. **You merge it. That is the decision to release.** The version is tagged, `sdk-v0.1.0`.
3. Every check runs again on that commit. Then the packages go to npm and PyPI, without a stored
   password: both know the workflow itself.
4. At last the new version is installed into empty projects, for the web, Node, a phone and Python, and
   joins a room with each.

Before 1.0, a change that breaks something raises the middle number (0.1 to 0.2), and everything else the
last one or, for something new, the middle one as well.

If step 3 breaks off, start the `release` workflow by hand with the tag. What is out already is passed over.

**A bad version is never deleted.** Mark it, and release the next one:

```bash
npm deprecate @aether-rt/client@0.1.0 "Loses writes in Safari. Use 0.1.1."
```

On PyPI that is "Yank", in the project's settings: pip then only installs it for those who ask for it by name.

## What has to be set up once, by the owner

1. An organization `aether-rt` on npm, with two-factor sign-in.
2. The first upload, by hand, because npm can only trust a workflow for a package that exists. Merge the
   release pull request while `SDK_RELEASES` is not `on`, and then on that commit:
   ```bash
   yarn install --immutable && buf generate && yarn build
   node scripts/publish-npm.mjs --pack ./first
   npm login
   for name in protocol client react react-native server; do npm publish ./first/aether-rt-$name-*.tgz --access public; done
   ```
3. For each of the five packages, in its settings on npmjs.com under "Trusted publishing": GitHub Actions, this repository, workflow
   `release.yml`, environment `npm`. Then, under "Publishing access", disallow tokens.
4. An account on PyPI with two-factor sign-in, and there, under "Publishing", a **pending publisher**:
   project `aether-rt`, this repository, workflow `release.yml`, environment `pypi`. PyPI needs no first
   upload by hand. It does not hold the name until then, though.
5. In this repository: two environments called `npm` and `pypi` (Settings, Environments); "Allow GitHub Actions to create
   and approve pull requests" (Settings, Actions, General); and the variable:
   ```bash
   gh variable set SDK_RELEASES --body on
   ```
   With it on, the workflow tags the release that you merged in step 2, runs the checks, finds the version on
   npm already, sends the Python package to PyPI, and tries both out.

## What is checked on every change

| | |
|---|---|
| `yarn check:sdk-size` | what an app downloads for the SDK, against a limit |
| `node scripts/publish-npm.mjs --dry-run` | everything of a release but the upload |
| `yarn e2e --project=outside` | the packed packages in an empty project: what is in them, `import` and `require` with their types, every example in the docs, and the [first page](sdk.md) as it says, in a browser against the real server |

With `AETHER_SDK_VERSION=0.1.0` in front, the last one takes the packages from npm instead.
