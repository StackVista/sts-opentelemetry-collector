# Release

The Release workflow runs daily at 13:17 UTC. It publishes a patch from `main`
after CI passes when the changes since the last release are limited to dependency
and build-tool updates. Documentation, CI-only maintenance, and test-only edits
do not trigger a release. Go workspace and module files are checked even under
test directories.

For application changes, or to release immediately, run **Release** on `main`
and select the version increment. Run it once after introducing the workflow to
establish the baseline for scheduled releases. Direct tag pushes also work.

## Commands

```sh
git checkout main
git tag vX.Y.Z
git push origin vX.Y.Z
```

Example:

```sh
git tag v0.0.35
git push origin v0.0.35
```

## What happens next

Pushing a `v*` tag triggers `.github/workflows/build.yaml`, which:

- builds the collector image
- runs Trivy scans
- publishes the multi-platform server (`vX.Y.Z`) and agent (`vX.Y.Z-agent`) images

If publishing fails after creating a tag, rerun the CI run for that tag. If no
run started, dispatch CI on the existing tag with
`gh workflow run build.yaml --ref vX.Y.Z`.

The Release workflow blocks while the highest release tag is outside `main`
or either image manifest is missing. Remove an accidental tag only after
confirming it was never published. If the tagged workflow itself is broken,
fix it on `main`, wait for CI, then push a new, higher release tag using the
commands above. Keep the existing tag and any images it already published.

## Test tags

For a test release, use a tag matching `test-*`.

```sh
git tag test-my-release
git push origin test-my-release
```
