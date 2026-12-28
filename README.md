# OpenTransfer

**Zero-install, peer-to-peer file & text transfer directly in your browser.**

Just open the website on any two devices — **no app download, no account, no VPN**.

[![Version](https://img.shields.io/badge/version-3.0.0-5e826b.svg)](CHANGELOG.md)
[![Python](https://img.shields.io/badge/python-3.12%2B-34d399.svg)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/backend-FastAPI-009688.svg)](https://fastapi.tiangolo.com/)
[![License](https://img.shields.io/badge/license-MIT-a78bfa.svg)](LICENSE)
[![Live Demo](https://img.shields.io/badge/demo-opentransfer--theta.vercel.app-10b981.svg)](https://opentransfer-theta.vercel.app)

---

## Live Demo

Try it immediately on your phone and laptop: **https://opentransfer-theta.vercel.app**

---

## Features

- **Same Wi-Fi Auto-Discovery** — Devices on the same network appear automatically on a PairDrop-style radar using IPv4 bucketing, IPv6 `/64` prefix matching, and a dual-stack IPv4 bridge (so an IPv6 iPhone and an IPv4 Windows laptop still discover each other).
- **Cross-Network Room Pairing** — Tap **Pair Across Networks** to create a 6-digit room code and scannable QR link to transfer between different networks (e.g., mobile data ↔ Wi-Fi).
- **Direct WebRTC + E2E Encrypted Relay Fallback** — Uses glare-free WebRTC Perfect Negotiation (`DIRECT LAN` / `DIRECT P2P`) when networks permit, and settles smoothly on an **end-to-end encrypted WebSocket relay** (`E2E RELAYED`, ECDH `P-256` + AES-256-GCM via Web Crypto API) when strict NAT/CGNAT blocks direct connections — so the relay server only forwards unreadable ciphertext in RAM with zero infinite reconnect loops.
- **OPFS Disk Streaming (Near-Zero RAM)** — Incoming files stream straight to temporary disk storage via the browser's built-in **Origin Private File System (OPFS)** inside a Web Worker (`SyncAccessHandle` for iOS Safari 15.2+ & desktop browsers, with automatic `createWritable` / RAM fallbacks). Clearing received items immediately revokes object URLs and deletes temp files.
- **Two-Way Live Progress Bars** — Both sender and receiver see live percentage, bytes transferred, speed, and ETA. On mobile, incoming transfers appear in a pinned top floating banner so you never miss them.
- **Two-Way Mid-Transfer Cancel** — Either the sender or receiver can cancel a transfer midway. Sending stops immediately (skipping remaining files in a batch) and the other device displays a clear **CANCELLED** status banner and toast.
- **Text & Multi-File Transfer** — Beam large text snippets, links, or multi-thousand-word prompts with one-click copy, or send multiple files (with inline image previews on receive).
- **Auto-Download & `OpenTransfer` Folder Saving** — Incoming files automatically download on completion (with an **Auto-save: ON/OFF** toggle). On desktop **Chrome/Edge**, tap **Set OpenTransfer Folder** once to save only OpenTransfer files straight into `Downloads\OpenTransfer\` (persisted via IndexedDB, without changing your browser's global Downloads folder). On **iPhone/Android**, browser sandboxes don't let websites create an isolated app folder like a native app does — files save safely to your normal **Downloads** folder, with a **Save to Files** (Web Share API) button to place them into an `OpenTransfer` folder whenever you want. Text messages stay in-page for one-click copy.
- **Zero Server Storage** — Files and messages are never written to disk, logged, or stored in a database on the server.
- **Installable PWA** — Add to Home Screen on iOS Safari or install from Chrome/Edge for an app-like experience.
- **Optional TURN Support** — Out-of-the-box support for static `TURN_URL` credentials or dynamic short-lived **Cloudflare Realtime TURN** keys (`CF_TURN_KEY_ID` + `CF_TURN_API_TOKEN`) with in-memory TTL caching.
- **Clean Network-Switch Handling** — Persistent `deviceId` eviction prevents duplicate "ghost" devices when switching between Wi-Fi and 4G/5G, backed by `6.5s` stale-peer pruning and `no-store` cache headers.

---

## How It Works

```mermaid
flowchart LR
    A["Device A (Browser / PWA)"] <-->|"WSS Signaling & Optional Relay"| S["FastAPI Signaling Server"]
    B["Device B (Browser / PWA)"] <-->|"WSS Signaling & Optional Relay"| S
    A <-->|"1. Preferred: Encrypted WebRTC DataChannel (LAN / P2P)"| B
    A -.->|"2. Fallback: Ephemeral Pass-Through Relay"| S
    S -.->|"Ciphertext forwarded in RAM only (zero storage)"| B
```

1. Both devices open OpenTransfer and connect to `/ws` with a persistent `deviceId` and device metadata (`kind`, `os`, optional `name` and `room`).
2. The server places devices into hashed LAN buckets (`lan:<hash>`) using their normalized IPv4 or IPv6 `/64` prefix, plus an optional dual-stack public IPv4 hint (`lan-hint`) and any shared 6-digit room (`code:<ROOM>`).
3. When two devices see each other, the deterministic initiator starts WebRTC **Perfect Negotiation** (`RTCDataChannel` with `ordered: true`).
4. If the connection establishes on the same Wi-Fi, both sides display **`DIRECT LAN`**; across networks, **`DIRECT P2P`**.
5. If carrier NAT/firewall blocks direct P2P (and no TURN server is configured or reachable), the connection settles cleanly on **`E2E RELAYED`**, derives a shared **ECDH `P-256` + AES-256-GCM** key directly between the two browsers, and forwards encrypted `48 KB` chunks ephemerally over the WebSocket without storing or reading anything on the server.
6. On the receiving device, incoming chunks stream directly into **OPFS** disk storage via a Web Worker (keeping RAM usage low on phones and laptops), and clicking **Clear** immediately frees both object URLs and temporary disk files.

---

## Quick Start (Local)

### Prerequisites
- Python **3.12+**
- Node.js (optional, only for `node --check static/app.js` syntax verification)

### Setup & Run

```bash
git clone https://github.com/Rafid-Rayyan/OpenTransfer.git
cd OpenTransfer

python -m venv venv
# Windows (PowerShell):
.\venv\Scripts\Activate.ps1
# macOS / Linux:
# source venv/bin/activate

pip install -r requirements.txt
uvicorn server:app --host 0.0.0.0 --port 8090
```

Open `http://localhost:8090` in your browser. For testing on your phone over local Wi-Fi, open `http://<your-pc-lan-ip>:8090`.

> **Note:** Modern browsers restrict certain APIs (like Clipboard API on some platforms and service workers/PWA install) on plain `http://` origins other than `localhost`. Deploy behind HTTPS for full mobile PWA behavior.

### Run with Docker

```bash
docker build -t opentransfer .
docker run --rm -p 8090:8090 -e PORT=8090 opentransfer
```

---

## Deployment

### Vercel (Zero Config)
This repository ships with [`vercel.json`](vercel.json) configured for FastAPI on Vercel:

1. Push this repository to GitHub.
2. Import the repository in [Vercel](https://vercel.com/new).
3. Framework Preset is auto-detected as **FastAPI** — click **Deploy**.
4. Optionally add environment variables under **Project Settings → Environment Variables**.

### Render
[`render.yaml`](render.yaml) is included for one-click Docker deployment on Render:

1. Connect the GitHub repository in Render as a Blueprint or Web Service.
2. Render builds [`Dockerfile`](Dockerfile) and monitors `/api/health`.

### Self-Hosted / Reverse Proxy
Run `uvicorn server:app --host 0.0.0.0 --port 8090` behind Nginx, Caddy, or Cloudflare Tunnel with:
- HTTPS / WSS enabled
- WebSocket upgrade headers preserved
- Real client IP headers forwarded (`CF-Connecting-IP`, `X-Real-IP`, or `X-Forwarded-For`) so same-Wi-Fi discovery works accurately

> **Scaling note:** Peer presence and rooms are stored in memory inside `SignalingHub` for simplicity and zero persistence. Run a single worker process per instance (the default) unless you add a shared pub/sub layer such as Redis.

---

## Configuration (Environment Variables)

All environment variables are **optional**. Copy [`.env.example`](.env.example) if configuring locally.

| Variable | Default | Description |
| --- | --- | --- |
| `OT_ROOM_SALT` | `opentransfer-v1` | Salt used to SHA-256 hash LAN network bucket identifiers in memory. Set a unique random value in production. |
| `CF_TURN_KEY_ID` | *(unset)* | Optional Cloudflare Realtime TURN Key ID for generating cached short-lived TURN credentials. |
| `CF_TURN_API_TOKEN` | *(unset)* | Optional Cloudflare Realtime TURN API token (paired with `CF_TURN_KEY_ID`). |
| `TURN_URL` | *(unset)* | Optional static TURN server URL(s), comma-separated (e.g., `turn:turn.example.com:3478`). |
| `TURN_USERNAME` | *(unset)* | Optional username for static `TURN_URL`. |
| `TURN_CREDENTIAL` | *(unset)* | Optional credential/password for static `TURN_URL`. |
| `PORT` | `8090` | Listening port used by Docker / Render. |

When no TURN variables are set, OpenTransfer uses public STUN servers plus the built-in encrypted WebSocket relay fallback automatically.

---

## API Endpoints

| Endpoint | Method / Proto | Description |
| --- | --- | --- |
| `/` | `GET` | Main web app / PWA shell (`Cache-Control: no-store`). |
| `/manifest.json` | `GET` | Web App Manifest (`no-store`). |
| `/api/health` | `GET` | Health status, app version, connected peer/room counts, TURN/relay state. |
| `/api/ice-servers` | `GET` | Returns STUN (and cached TURN, if configured) ICE server list. |
| `/api/new-room` | `GET` | Generates a random 6-digit pairing room code. |
| `/api/qr?url=<url>` | `GET` | Returns a PNG QR code for `http://` or `https://` invite URLs (rejects other schemes). |
| `/ws` | `WebSocket` | Real-time signaling, peer discovery roster, heartbeats, and ephemeral relay fallback. |

---

## Testing & Checks

```bash
# Backend signaling, LAN discovery, room isolation, eviction, and TURN tests
pytest -v

# Frontend JavaScript syntax check
node --check static/app.js
```

GitHub Actions automatically runs both checks on every push and pull request via [`.github/workflows/ci.yml`](.github/workflows/ci.yml).

---

## Project Structure

```text
OpenTransfer/
├── .github/
│   ├── ISSUE_TEMPLATE/
│   │   ├── bug_report.md
│   │   └── feature_request.md
│   ├── PULL_REQUEST_TEMPLATE.md
│   └── workflows/
│       └── ci.yml
├── static/
│   ├── app.js          # WebRTC Perfect Negotiation, relay fallback, radar UI, cancel logic
│   ├── index.html      # Single-page PWA markup
│   ├── manifest.json   # PWA web app manifest
│   └── styles.css      # Dark glassmorphic responsive UI
├── tests/
│   └── test_signaling.py
├── .dockerignore
├── .env.example
├── .gitignore
├── CHANGELOG.md
├── CODE_OF_CONDUCT.md
├── CONTRIBUTING.md
├── Dockerfile
├── LICENSE
├── pyproject.toml
├── render.yaml
├── requirements.txt
├── SECURITY.md
├── server.py           # FastAPI signaling & ephemeral pass-through relay server
└── vercel.json
```

---

## Practical Limits

OpenTransfer imposes **no hard-coded limit** on file count or file size — files are sent sequentially in `48 KB` chunks. In practice:

- **Device storage & browser RAM:** Incoming files stream to disk via **OPFS** (Origin Private File System) in modern browsers (including iOS Safari 15.2+ and desktop Chrome/Edge/Firefox), keeping RAM usage very low. If OPFS is unavailable (e.g., restricted private browsing), it falls back to in-memory buffering (~300 MB–1 GB practical on mobile, 1–4+ GB on desktop).
- **Serverless relay duration (Vercel):** On `DIRECT LAN` / `DIRECT P2P`, files never touch Vercel. On `E2E RELAYED`, very long single transfers (several minutes straight) can be cut off by serverless WebSocket duration limits. For multi-GB cross-network transfers, self-host via Docker/Render or configure TURN credentials.
- **Screen lock / background sleep:** If a phone sleeps or drops connection for more than 18 seconds mid-transfer, the transfer stops cleanly (pause/resume is not yet implemented).
- **Plain HTTP dev origins:** Browsers only expose `crypto.subtle` (needed for E2E relay encryption) on `https://` and `http://localhost`. On plain `http://192.168.x.x` LAN dev URLs, relay mode falls back to unencrypted `ws://` for local testing only.

---

## Privacy & Security

- **Zero persistence:** Messages and files are never stored on the server, written to disk, or logged.
- **End-to-end encryption on both paths:** Direct transfers use WebRTC **DTLS**; relay fallback uses ephemeral **ECDH `P-256` + AES-256-GCM** encryption in browser RAM (via Web Crypto API on HTTPS / `localhost`).
- **Room isolation:** Peers on different networks cannot discover each other or exchange signals/relayed data unless they share a room code.
- **Hashed network keys:** Public IPs are hashed with SHA-256 + `OT_ROOM_SALT` into ephemeral in-memory room keys.
- **Input validation:** Room codes, device IDs, IPv4 hints, and QR URL schemes are validated server-side.
- See [`SECURITY.md`](SECURITY.md) for reporting vulnerabilities and technical notes (including the out-of-band verification caveat for ephemeral ECDH).

---

## Contributing

Contributions are welcome! Please read [`CONTRIBUTING.md`](CONTRIBUTING.md) and [`CODE_OF_CONDUCT.md`](CODE_OF_CONDUCT.md) before opening a pull request.

## License

Released under the [MIT License](LICENSE).
