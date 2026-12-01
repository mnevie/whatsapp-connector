# Contributing to Mnevie WhatsApp Connector

Thank you for contributing to `mnevie/whatsapp-connector`! All contributions are licensed under the [Apache License, Version 2.0](LICENSE).

## Developer Certificate of Origin (DCO)

Every commit in this repository **must** include a DCO `Signed-off-by` trailer certifying your right to submit the contribution under the [Developer Certificate of Origin v1.1](https://developercertificate.org/):

```bash
git commit -s -m "feat: add connector runtime check"
```

This adds a line of the form:

```text
Signed-off-by: Your Name <you@example.com>
```

## Architectural & OSS Boundaries

1. **Zero private Mnevie core imports:** Only public `Apache-2.0` Mnevie SDKs (`@mnevie/ingestion-protocol`, `@mnevie/ingestion-client`, `@mnevie/connector-kit`) are permitted (`check:boundaries` enforces this).
2. **Platform isolation:** Direct `process.platform` or `os.platform()` access is forbidden in `src/`; delegate OS-specific behavior to `@mnevie/connector-kit/platform` (enforced by ESLint).
3. **Zero secrets, internal URLs, or PII:** Never commit tokens, WhatsApp auth states, internal cluster addresses, or real user phone numbers/emails/message payloads.

## Local Verification

Before opening a pull request, run:

```bash
pnpm install --frozen-lockfile
pnpm run lint
pnpm run typecheck
pnpm run test
pnpm run package:smoke
pnpm run smoke:electron
```
