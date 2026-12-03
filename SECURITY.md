# Security Policy

## Supported versions

Only the latest release receives security fixes; there are no long-term-support
branches, and a fix ships as the next release rather than being backported to an
earlier one. Staying current is the supported path; the changelog marks every
change an upgrade may require of your code as **Breaking:**.

| Version          | Supported          |
| ---------------- | ------------------ |
| latest release   | :white_check_mark: |
| anything earlier | :x:                |

## Reporting a vulnerability

Please report security vulnerabilities **privately**. Do not open a public
issue, pull request, or discussion for them.

Use GitHub's private vulnerability reporting:

1. Go to the repository's **Security** tab.
2. Click **Report a vulnerability**
   ([direct link](https://github.com/gojargo/jargo/security/advisories/new)).
3. Describe the issue, including affected versions and, where possible, a
   minimal reproduction.

We aim to acknowledge a report within a few business days and will keep you
updated as we investigate and prepare a fix. Once a fix is available we will
coordinate disclosure and credit you in the advisory, unless you prefer to
remain anonymous.

## Verifying a release

jargo is a library, distributed as Go source through the module proxy. The go
command checks every module it downloads against the public checksum database
(`sum.golang.org`), so a release cannot be altered after it is published
without the download failing; nothing needs verifying by hand.

Releases up to and including `v1.2.0` also attached two example programs as
binaries, with `checksums.txt` signed by cosign keyless (from `v0.2.0` on, the
release workflow also attested their build provenance). To check one of those:

```sh
cosign verify-blob \
  --certificate checksums.txt.pem \
  --signature checksums.txt.sig \
  --certificate-identity-regexp '^https://github.com/gojargo/jargo/' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  checksums.txt
sha256sum --check --ignore-missing checksums.txt
gh attestation verify jargo_<version>_linux_amd64.tar.gz --repo gojargo/jargo
```

## Scope

jargo is a library and a set of example bots. Vulnerabilities in jargo's own
code (the pipeline, transports, providers, and audio handling) are in scope.
Issues in upstream dependencies, the underlying ONNX Runtime, or third-party
provider APIs should be reported to those projects, though we welcome a heads-up
if jargo's use of them is affected.
