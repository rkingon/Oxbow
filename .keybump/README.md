# Changes

A pull request that changes `src/` or `Directory.*.props` adds a change here, and the next release merges it into
[CHANGELOG.md](../CHANGELOG.md). Run `dotnet keybump add --bump major|minor|patch`, then write what changed under
`## Upgrading`, `## Added`, `## Changed`, `## Fixed` or `## Load qualification`. Never add to the changelog by hand.
The `no-changelog` label waives the change file for a pull request that needs none. The change files are still
validated.

A push to main opens a **Release** pull request. Write its opening paragraph, then merge it to publish. Releases stay on
the rc line until `"pre": "rc"` is deleted from [config.json](config.json). Delete it while a change is pending, or
along with one: with nothing pending, no release is drafted.

The `KEYBUMP_TOKEN` secret, a fine-grained token with Contents, Pull requests and Workflows write, lets the release
pull request's checks start on their own and tags a release whose workflows differ from main's. Without it, those
checks wait for approval.

If publishing pushes the packages but `gh release create` fails, create the release by hand from the commit
`dotnet keybump unpublished` names, with `--prerelease` only for a version with a `-`. Don't use a bare `git tag`: it
marks the version published without a GitHub release.

```shell
gh release create v<version> --target <commit> --title "Oxbow <version>" --prerelease \
  --notes "$(dotnet keybump notes <version> --link-base https://github.com/rkingon/Oxbow/blob/v<version>/)"
```
