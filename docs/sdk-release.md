# Releasing the SDK

The SDK's packages (`protocol`, `client`, `react`, `react-native` and `server`) have one version number, and
go out together. `packages/media` is not published. Aether's own server is not part of this.

**Nothing is published yet, and nothing can be:** the release workflow does nothing until the repository
variable `SDK_RELEASES` is `on`, and npm does not know it yet.

## How a release goes

1. Pull request titles say what a change is (`feat(client): …`, `fix(react): …`). From them, release-please
   keeps **one pull request open** with the next version and its changelog
   (`packages/CHANGELOG.md`). Only changes to something in `packages/` count.
2. **You merge it. That is the decision to release.** A workflow wrote it, so its checks wait until you press
   "Approve workflows to run". Once it is merged, the version is tagged, `sdk-v0.1.0`, and the workflow
   starts once more on that tag.
3. Every check runs again on the tagged commit. Then the packages go to npm and PyPI, without a stored
   password: both know the workflow itself.
4. At last the new version is installed into empty projects, for the web, Node, a phone and Python, and
   joins a room with each.

Before 1.0, a change that breaks something raises the middle number (0.1 to 0.2), and everything else the
last one or, for something new, the middle one as well.

If step 3 breaks off, start it again on the tag. What is out already is passed over.

```bash
gh workflow run release.yml --ref sdk-v0.1.0
```

**A bad version is never deleted.** Mark it, and release the next one:

```bash
npm deprecate @aether-rt/client@0.1.0 "Loses writes in Safari. Use 0.1.1."
```

On PyPI that is "Yank", in the project's settings: pip then only installs it for those who ask for it by name.

## What has to be set up once, by the owner

In this order, and the last two steps within two days of each other:

1. An organization `aether-rt` on npm and an account on PyPI, both with two-factor sign-in.
2. In this repository, under Settings:
   - Environments: `npm` and `pypi`. Under "Deployment branches and tags" each takes only the tags `sdk-v*`.
     Make yourself a required reviewer of both, and each upload waits until you press a button. Otherwise whoever can
     push a tag can publish.
   - Actions, General: "Allow GitHub Actions to create and approve pull requests".
3. An upload by hand, because npm lets you trust a workflow only for a package that is there. In a fresh clone
   of main, where the version is still 0.0.0 and no old files lie around that would be packed too:
   ```bash
   yarn install --immutable && buf generate && yarn build
   npm login && node scripts/publish-npm.mjs
   ```
4. On PyPI, under "Publishing", a **pending publisher**: project `aether-rt`, this repository, workflow
   `release.yml`, environment `pypi`. PyPI needs no first upload by hand. It does not hold the name until
   then, though.
5. On npmjs.com, in the settings of each of the five packages, under "Trusted publishing": GitHub Actions, this
   repository, workflow `release.yml`, environment `npm`, and allow `npm publish`. Under "Publishing access",
   disallow tokens. **npm forgets a trusted publisher that has published nothing within two days,** so do
   the next step right after this one.
6. Switch it on, and release 0.1.0:
   ```bash
   gh variable set SDK_RELEASES --body on
   gh workflow run release.yml
   ```
   Then look at the release pull request, and merge it.

## What is checked on every change

| | |
|---|---|
| `yarn check:sdk-size` | what an app downloads for the SDK, against a limit |
| `node scripts/publish-npm.mjs --dry-run` | everything of a release but the upload |
| `yarn e2e --project=outside` | the packed packages in an empty project: what is in them, `import` and `require` with their types, every example in the docs, and the [first page](sdk.md) as it says, in a browser against the real server |

With `AETHER_SDK_VERSION=0.1.0` in front, the last one takes the packages from npm instead.
