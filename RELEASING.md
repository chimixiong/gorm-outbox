# Releasing

The module is `github.com/chimixiong/gorm-outbox`. Versions follow SemVer; during 0.x, minor releases
may change the API. Every release is tagged from `main` after CI is green.

## Checklist

1. Sync the docs: `README.md` and `README.zh-CN.md`, `CHANGELOG.md` and `CHANGELOG_zh-CN.md`, and the
   affected files under `outbox/skills/`. Public API or behavior changes need a migration note in the
   changelog; add the new version heading and move any pending entries under it.
2. Run the full local gate with a reachable MySQL:

   ```bash
   make check
   OUTBOX_TEST_DSN='outbox:outbox@tcp(127.0.0.1:3306)/outbox_test?charset=utf8mb4&parseTime=True&loc=Local' \
     make test-integration
   ```

3. Commit the version bump, create an annotated tag, and push both:

   ```bash
   git tag -a vX.Y.Z -m "vX.Y.Z"
   git push origin main
   git push origin vX.Y.Z
   ```

4. Wait for all CI jobs on the tag (the test matrix on Go 1.26/1.27 and MySQL 8.0/8.4, plus lint
   and vuln). A tag must not be published while CI is red.
5. Verify the module resolves through the proxy before announcing it:

   ```bash
   GOPROXY=https://proxy.golang.org go list -m -versions github.com/chimixiong/gorm-outbox
   ```

6. If a bad tag was published, do not delete the tag silently: fix forward with a new patch version.
   The module proxy caches versions, so a republished tag under the same version may stay unavailable
   or inconsistent for consumers.

## What a release must not do

- Do not tag with a dirty working tree or a commit that differs from the tested `main`.
- Do not rewrite `CHANGELOG.md` history for a version that is already tagged; add a new section.
