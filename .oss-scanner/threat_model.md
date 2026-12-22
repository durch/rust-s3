# Threat model

## What this project does and where untrusted input enters

A client library for Amazon S3 and compatible object storage. The workspace has
three crates, all in scope:

- `s3/` (`rust-s3`): builds, signs and sends requests, and parses responses
- `aws-creds/`: loads and refreshes credentials
- `aws-region/`: maps regions and custom endpoints to hosts

Treat these as adversarial:

- Everything in an HTTP response: status, headers, XML and JSON bodies, object
  bytes, ETags, upload IDs, continuation tokens and redirects. The endpoint may
  be a third-party S3-compatible service, or plain HTTP on a hostile network.
- Object keys, prefixes, tags, metadata, content types, query values and copy
  sources. Applications often pass these through from their own users.
- Object content being uploaded.

Treat these as trusted:

- The application calling the library, and its choice of endpoint, bucket, proxy
  and Cargo features
- Environment variables, the AWS credentials file and the web identity token file
- The holder of the credentials

Being trusted does not make a value safe to disclose. Credentials must still not
leak through any of the paths below.

## Components that matter most

1. Credential confidentiality. Secret keys, session tokens, container
   authorization tokens and web identity tokens must not reach `Debug` or
   `Display` output, logs, error values, or any host other than the one they are
   meant for. This includes redirects and proxies.
   See `aws-creds/src/credentials.rs` and `s3/src/request/`.
2. Request integrity. A key, header or query value must not change which bucket,
   object, operation or host a signed request addresses. Look at encoding and
   canonicalization, query injection, header injection, path normalization, and
   differences between what is signed and what is sent.
   See `s3/src/signing.rs` and `s3/src/request/request_trait.rs`.
3. Presigned URLs and POST policies. They must not grant more than the caller
   asked for: a different key, method, expiry, size range or set of headers.
   See `s3/src/post_policy.rs` and the `presign_*` methods.
4. Credential sources: container and EKS endpoints, instance metadata, STS, and
   refresh behavior when several tasks share one `Bucket`.
5. Response parsing. Hostile XML or headers must not cause a panic, unbounded
   recursion, or CPU or memory use out of proportion to the response size.
6. Storage integrity. A failed upload, copy, multipart completion or delete must
   not be reported as a success, and data must not be silently truncated,
   reordered or written to the wrong key.

Tokio is the default runtime and matters most. The async-std and sync runtimes
are supported and in scope. Always check whether a finding affects all three,
because each has its own request backend.

Lower priority: `examples/`, `scripts/`, Makefiles and test code.

## How to exercise it

The checkout is at `/src`. `Cargo.lock` was generated while the image was built,
and all dependencies are available offline.

- `make test` runs the credential-free suite in every runtime and TLS
  configuration.
- `cargo test -p rust-s3 --lib <filter>` runs a focused test on default features.
- For the other runtimes, run from `s3/` with `--no-default-features` and either
  `--features async-std-native-tls,tags,fail-on-err` or
  `--features sync-native-tls,tags,fail-on-err`.

Tests marked `#[ignore]` need real provider credentials or a running MinIO server.
Do not count their failure as a finding. To reproduce a problem, use a loopback
HTTP server as the existing tests in `s3/src/bucket.rs` and
`s3/src/request/tokio_backend.rs` do.

`TESTING.md` lists the configurations. `AUDIT.md` records earlier findings,
repairs and known limits.

## How we rate severity

- Critical: a remote party with no credentials obtains usable credentials, or
  gets a request signed for a target of their choosing, in a default
  configuration.
- High: credentials disclosed to an unintended host, or to logs or errors in
  normal use; caller-supplied keys or values that change the bucket, object,
  operation or permissions of a signed request; TLS verification skipped without
  an explicit opt-in; silent data loss or corruption triggered by an attacker.
- Medium: a panic, hang or disproportionate resource use triggered by one
  response or by a plausible key or header; a false success without attacker
  control; any of the high cases that needs an unusual configuration.
- Low: hardening gaps, misleading errors, and problems only trusted application
  code can trigger.

State the runtime, the TLS backend and the features needed, and which side the
attacker controls.

## Anything to leave alone

- Advisories in dependencies. The older HTTP and TLS stack behind the async-std
  runtime has known advisories, recorded in `AUDIT.md`. A concrete exploit path
  through this library's own code is welcome; a list of advisory IDs is not.
- `set_dangerous_config` disabling certificate or hostname checks. That is its
  purpose. Checks being disabled without that call is a finding.
- Plain HTTP being used because the caller configured an `http://` endpoint.
- `get_object` holding a whole object in memory. Use the streaming methods for
  large objects. Unbounded buffering inside a streaming method is a finding.
- `Credentials` implementing `Serialize`, and its fields being public. Redacted
  `Debug` output is a guarantee; explicit serialization is the caller's choice.
- MD5 where the S3 protocol requires `Content-MD5`.
- Example credentials in tests and documentation. They are AWS's published
  placeholders or synthetic values.
