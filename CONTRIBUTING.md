# Contributing

Everyone who takes part follows the [Code of Conduct](CODE_OF_CONDUCT.md).

Report bugs, ask questions and suggest features in [issues](https://github.com/vedadiyan/vapor/issues). Discuss larger changes there first. Report vulnerabilities as described in [SECURITY.md](SECURITY.md).

## Pull requests

Before opening a pull request, run:

    gofmt -l .
    go vet ./...
    go test -race -cover ./...

Every type, function and method needs a documentation comment, including those that are not exported. Total test coverage must stay at 90% or more. Add user-visible changes to `CHANGELOG.md`.

New transports live in their own package, implement `vapor.Server`, and must be added to `portability_test.go`, which runs the same patterns through every transport.

## Sign-off

Every commit must be signed off, which certifies that you may submit it under the [Developer Certificate of Origin](https://developercertificate.org):

    git commit -s

This adds a line with your name and email address:

    Signed-off-by: Jane Doe <jane@example.com>
