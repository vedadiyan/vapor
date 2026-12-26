# Security self-assessment

Written by the project. It is not an independent audit.

## Metadata

| | |
|---|---|
| Software | https://github.com/vedadiyan/vapor |
| Language | Go |
| Security provider | No. Vapor is a library for serving requests |
| Dependencies | `go.mod`. An SBOM is attached to each release |

## Overview

Vapor receives requests from the network and passes them to handlers written by the application. It runs inside the process of the application, with the same permissions.

### Actors

- **Clients** send requests and are not trusted.
- **The application** provides handlers and configuration and is trusted.
- **The NATS server** delivers messages and is trusted to enforce its own permissions.

### Goals

- A request cannot crash the process or reach a handler that does not match it.
- Shutdown does not lose requests that were accepted, within the configured time.

### Non-goals

- Authentication and authorization. Applications add them as middleware.
- Rate limiting per client.

## Security functions

- TLS is available on every transport through Go's `crypto/tls`, and must be configured by the application.
- Panics in handlers are recovered on every transport.
- WebSocket connections from other origins are refused unless they are allowed.
- HTTP and WebSocket servers limit the time for reading headers. WebSocket messages are limited to 1 MiB by default.
- Readiness responses contain the names of failed checks, not their errors.

## Known risks

- HTTP bodies have no size limit unless `WithMaxBodyBytes` is used.
- The number of running handlers is not limited by default. Use `Limit`, the NATS `Config`, or `WithMaxHandlers`.
- Request metadata such as `X-Method`, `X-ID` and `X-PublishOnly` is set by the client and must not be trusted.
- Headers in a WebSocket message replace those of the handshake. Authorization that relies on a handshake header set by a proxy must take this into account.
- `Logger` writes subjects, which include the HTTP query string.

## Development practices

Pull requests are tested with the race detector, vetted, and scanned with `govulncheck` and CodeQL. Dependabot proposes updates. CI actions are pinned to commits. Releases have a signed provenance attestation.

## Security issues

See [SECURITY.md](../SECURITY.md).
