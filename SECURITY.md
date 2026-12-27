# Security Policy

## Supported Versions

| Version | Supported |
| --- | --- |
| `1.6.x` | Yes |
| `< 1.6.0` | No |

## Security & Privacy Architecture

OpenTransfer is designed to minimize server-side exposure:

- **Zero persistence:** Files and text messages are never stored on disk, logged, or persisted in a database.
- **Direct WebRTC encryption:** Direct transfers (`DIRECT LAN` / `DIRECT P2P`) use standard WebRTC DataChannels encrypted end-to-end with DTLS.
- **Room isolation:** The signaling server only forwards `signal` and ephemeral `relay` messages between peers sharing at least one active room (same LAN bucket or identical 6-digit pairing room code).
- **Hashed network keys:** Client IPs are converted into SHA-256 hashed room identifiers using `OT_ROOM_SALT`.
- **QR endpoint safety:** `/api/qr` only encodes `http://` and `https://` URLs up to 512 characters and rejects other schemes.
- **Secret handling:** Optional TURN credentials (`CF_TURN_API_TOKEN`, `TURN_CREDENTIAL`) are read strictly from environment variables and never exposed to browsers (except short-lived TURN session credentials returned via ICE servers when configured).

> **Important note on relay mode:** On `https://` (and `http://localhost`), `E2E RELAYED` mode derives an ephemeral shared **ECDH `P-256` + AES-256-GCM** key between the two browsers via the Web Crypto API and encrypts every metadata payload (`text`, `file-start` including filename/size/mime, `file-end`, `file-cancel`) and every binary chunk (`e2e-chunk`) with a fresh 12-byte IV before sending over `wss://`. The relay server only forwards opaque ciphertext in RAM. Note that because key exchange is unauthenticated (no out-of-band SAS/fingerprint verification yet), a compromised signaling server could theoretically attempt an active MITM — for strict authenticated E2E security across relays, self-host your own instance or configure a trusted TURN server. On insecure plain `http://192.168.x.x` LAN dev origins where `crypto.subtle` is unavailable, relay traffic falls back to plain `ws://`.

## Reporting a Vulnerability

Please **do not** disclose security vulnerabilities in public GitHub issues.

Instead, report vulnerabilities privately using **GitHub Security Advisories** (**Security → Report a vulnerability** on this repository). Include:

- A clear description of the issue and potential impact
- Steps to reproduce or a proof of concept
- Affected version / environment (browser, OS, hosting setup)

We aim to acknowledge reports promptly and coordinate a fix before public disclosure.
