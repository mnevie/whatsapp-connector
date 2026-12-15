> **DECOMMISSIONED & ARCHIVED:** `mnevie/whatsapp-connector` has been decommissioned and superseded by the unified Mnevie Desktop application ([`mnevie/messaging-connector`](https://github.com/mnevie/messaging-connector)).

# Mnevie WhatsApp Connector

Open-source Electron desktop app that runs a user's WhatsApp linked-device session locally on their own computer and sends policy-permitted events to the Mnevie Universal Ingestion API ([mnevie.com](https://mnevie.com)).

## Architecture Role & Untrusted-Client Posture

- **Local-only linked-device session:** WhatsApp sessions and credentials stay strictly on the user's computer — Mnevie hosts zero WhatsApp sessions.
- **Untrusted-client API posture:** Communicates exclusively over HTTPS with `https://ingest.mnevie.com/v1` via `@mnevie/ingestion-protocol` (`schemaVersion: "2.0"`) and `@mnevie/ingestion-client`. Mnevie servers enforce tenant isolation, generation fencing, and chat filter policy authoritatively.
- **Sibling repositories:** [`mnevie/connector-kit`](https://github.com/mnevie/connector-kit), [`mnevie/texting-connector`](https://github.com/mnevie/texting-connector).

## Platform Support Matrix

| Platform | Status | CI Runner |
|---|---|---|
| macOS 14+ (`arm64` / `x64`) | Target launch platform | `macos-latest` |
| Windows 10 (22H2+) / Windows 11 (`x64`) | Windows-ready from commit 1 | `windows-latest` |

## Local Quickstart

```bash
pnpm install --frozen-lockfile
pnpm run lint
pnpm run typecheck
pnpm run test
pnpm run package:smoke
pnpm run smoke:electron
```

## License

Licensed under the [Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE) and [SECURITY.md](SECURITY.md).
