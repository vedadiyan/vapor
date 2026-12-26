# Releases

Vapor follows [Semantic Versioning](https://semver.org). Before version 1.0, a minor version may contain breaking changes, which are listed in the changelog.

Releases are made when changes are ready. Security fixes are released as soon as possible.

## Steps

1. Move the entries under "Unreleased" in `CHANGELOG.md` to the new version and date, and merge that change.
2. Tag the commit on `master` and push the tag:

       git tag -s v0.1.0 -m v0.1.0
       git push origin v0.1.0

3. The `release` workflow runs the tests and publishes a source archive, an SBOM and checksums with a signed provenance attestation.

Published versions cannot be changed, because the Go module proxy keeps them. Fix mistakes in a new version, and add a `retract` directive to `go.mod` if needed.

## Verifying a release

    gh attestation verify vapor-v0.1.0.tar.gz --repo vedadiyan/vapor
