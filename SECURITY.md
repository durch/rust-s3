# Security policy

## Reporting a vulnerability

Please do not open a public issue, pull request or discussion for a suspected
vulnerability.

Report it privately in one of these ways:

- [GitHub private vulnerability reporting](https://github.com/durch/rust-s3/security/advisories/new)
- Email <github@drazenur.ch>, the project's security contact

Include the affected crate and version, the enabled Cargo features, a minimal
reproduction, and the impact you expect. Use synthetic credentials. Never send
real keys or tokens.

## Supported versions

Security fixes go into the latest published release of `rust-s3`, `aws-creds` and
`aws-region`. Older releases
do not receive backports.

## Scope

The three crates in this workspace: `rust-s3`, `aws-creds` and `aws-region`.
[The threat model](.oss-scanner/threat_model.md) describes the trust boundaries
and how we rate severity.

Vulnerabilities in third-party dependencies belong upstream. Do tell us if
the way this project uses a dependency makes the issue reachable, or if a
version constraint here blocks the fix.

## Disclosure

We coordinate disclosure with the reporter and publish a GitHub security
advisory once a fix is released. We also request a
[RustSec](https://rustsec.org/) advisory where one applies. Reporters are
credited unless they ask not to be.
