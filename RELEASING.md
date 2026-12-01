# Releasing

The weftmux crates are released together, at one version: `weftmux-proto`, `weftmux-core`, `weftmux-hyper`, `weftmux-cluster`, and the umbrella `weftmux`. The protocol keeps its own name and version, `WEFT/1`.

## Cutting a release

1. **Set the version.** In the root `Cargo.toml`, set `workspace.package.version` and the `version` of the five `weftmux-*` entries under `workspace.dependencies` to the new version.
2. **Write the notes.** Add a `## [x.y.z] - YYYY-MM-DD` section to `CHANGELOG.md`; it becomes the GitHub release text.
3. **Merge to `main`** through a pull request, so CI has run on exactly what is released.
4. **Tag and push:**

   ```sh
   git tag -a vx.y.z -m "weftmux x.y.z"
   git push origin vx.y.z
   ```

The `Release` workflow (`.github/workflows/release.yml`) then:

- checks that the tag matches every crate's version and that the changelog has the section;
- runs fmt, clippy, the tests, and `cargo publish --workspace --dry-run`;
- waits for approval if the `release` environment requires it;
- publishes the crates that are not on crates.io at this version yet, in dependency order;
- creates the GitHub release from the changelog section, marked as a pre-release when the version has a suffix such as `-alpha.1`.

A failed run can be re-run, or started again from the Actions tab with the tag as input: crates already published are skipped. Published versions cannot be replaced, only yanked (`cargo yank`), so a fix ships as a new version.

After the first non-pre-release, list the crates in `.github/semver-baseline`, one per line, so CI checks every change against the last release with `cargo-semver-checks`.

## One-time setup

**Trusted publishing.** The workflow gets a short-lived crates.io token from its GitHub identity, so the repository stores no token. On crates.io, for each of the five crates, open **Settings → Trusted Publishing** and add a GitHub publisher:

| Field | Value |
| --- | --- |
| Repository owner | `prasenjit-net` |
| Repository name | `weftmux` |
| Workflow filename | `release.yml` |
| Environment | `release` |

**The `release` environment.** In the repository's **Settings → Environments**, create `release`. Adding required reviewers makes every publish wait for approval, and restricting it to tags matching `v*` stops branches from using it.

## History

`0.1.0-alpha.1` was published by hand on 1 December 2026, from the `release/alpha-1` branch, to claim the crate names before the stacked pull requests merged. Its tag, `v0.1.0-alpha.1`, ran the workflow for the GitHub release only.
