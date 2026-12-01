# Security Policy

## Reporting a Vulnerability

Please **do not** report security vulnerabilities through public GitHub issues, discussions, or pull requests.

Report security vulnerabilities privately via GitHub Private Vulnerability Reporting:
- https://github.com/mnevie/whatsapp-connector/security/advisories/new

## Triage SLA

Mnevie Core Engineering acknowledges and triages security reports within **2 business days**.

## Supported Versions

Security fixes are released for the latest `main` branch and current `0.x` releases.

## Zero-PII Reporting Rule

Never include personal or sensitive data in vulnerability reports, crash dumps, or diagnostics attachments:
- No OAuth tokens, refresh tokens, WhatsApp session credentials, or encryption keys
- No local SQLite database files or OS keychain exports
- No message bodies, contact names, phone numbers, or email addresses

## Architectural Security Posture

`mnevie/whatsapp-connector` runs locally on the user's computer and communicates exclusively over HTTPS with the Mnevie Universal Ingestion API (`https://ingest.mnevie.com/v1`):
- WhatsApp linked-device sessions remain strictly on the user's local machine.
- Mnevie servers enforce tenant isolation, generation fencing, and ingestion policy authoritatively.
- Zero internal cluster credentials, database connections, or LLM API keys exist in this repository.
