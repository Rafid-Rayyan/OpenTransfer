# Changelog

All notable changes to **OpenTransfer** are documented in this file.

## [3.2.0] - 2026-12-30
### Added
- **Unified Sent & Received Activity Feed:** Outgoing texts and files now appear in your own activity feed alongside received items, so you can track everything you've sent (with recipient name, timestamp, `↑ Sent` / `↓ From` badges, image thumbnails, one-click `Copy` on sent texts, and `Cancelled` status if stopped midway). Clearing history revokes both sent and received thumbnail URLs.

## [3.1.0] - 2026-12-28
### Added & Fixed
- **Orbital Radar on ALL Viewports (Light & Dark):** Added the compact orbital radar (concentric rings, dashed crosshairs, rotating sage/seafoam conic sweep, centered self node, and orbiting peer badges with `LAN` / `P2P` / `Relay` / `Stale` mode tags) directly on Phone (`< 768px`) above the tactile **`TAP TO SEND FILES`** pill CTA, matching both Light Sage and Midnight Blue-Black Dark themes.
- **Parallel 3-Layer LAN Discovery Fallback:** Combines (a) local WebRTC ICE host-candidate probing (detecting campus/router client isolation) + `BroadcastChannel` tab discovery, (b) room-scoped presence heartbeat every `3.5s` with extended `14s` server TTL so mobile hiccups never drop peers prematurely, and (c) STUN + TURN/Auto-Relay fallback with clear per-peer route badges.
- **Post-Transfer Room Persistence & Manual Reconnect:** Never tears down the signaling socket, peer table, or room membership when a transfer ends, cancels, or times out. Auto-renegotiates a fresh WebRTC DataChannel when a channel closes after transfer, guards in-flight transfers against `sameLan` flicker teardown, and exposes a one-tap **`Reconnect`** button (backed by signaling `reconnect-request`) whenever a peer heartbeat drops.
- **No Auto-Open / Viewport Hijack on Mobile Downloads:** Removes inline viewer auto-opening on mobile. Download anchors use an isolated `application/octet-stream` Blob URL (`dlUrl`) so saving always triggers a standard download prompt; on iOS Safari, incoming files queue safely in **Received Files** (and the completion sheet) with explicit **Save** and **Files** share-sheet buttons instead of hijacking the viewport.

## [3.0.0] - 2026-12-28
### Changed
- **Dedicated Multi-Viewport Responsive Architecture:** Rebuilt the interface with three purpose-built layouts instead of a stretched mobile view — zero bottom tab bars or buried sub-menus:
  - **Phone (`< 768px`):** Single-column core stack with compact room status card, large circular **`TAP TO SEND FILES`** hero button, inline **Paste & Send Text** bar, horizontal one-tap device chips (+ **`Send to All`**), inline auto-saved received feed, and compact footer room/copy bar.
  - **Tablet (`768px–1199px`):** Dual-pane hub — Left pane with concentric device radar, quick device cards, and status summary; Right pane with dashed dropzone, quick target chips, inline text beam bar, and auto-received feed.
  - **Desktop (`>= 1200px`):** Full 3-column workspace — Connected Network radar & quick cards (Col 1), full-height Drag-and-Drop dropzone + inline text beam bar (Col 2), and Automatic Transfer & Inbox queue with thumbnails, Open Folder, Clear History, and Auto-Save toggle (Col 3).
- **Light Sage & Seafoam + Midnight Dark Theme System:** Defaults to calm alabaster/white/sage (`#F6F7F4`, `#FFFFFF`, `#DCE3DC`, `#5E826B`, `#8FB09D`) with a one-tap **Midnight Blue-Black & Sage** dark mode (`#0B0F19`, `#131926`, `#263147`, `#7FA68E`, `#9EC2AE`) persisted in `localStorage`.
- **Zero-Friction Instant Send & Multi-Recipient `Send to All`:** Picking or dropping files starts transferring immediately to the selected device (or auto-selects when only 1 device is online). When 2+ devices are connected, a **`Send to All`** chip broadcasts files or text to every peer.
- **Active Transfer & Auto-Saved Completion Sheets:** Calm circular sage progress ring, animated wave connection line, speed/ETA, immediate file tray, **Pause / Resume**, two-way **Cancel**, minimize support, and an auto-saved completion summary sheet.

## [2.0.0] - 2026-12-28
### Changed
- **Neo-Brutalist Aurora Bento Redesign:** Complete visual overhaul matching the 5-screen design spec — warm ivory cream (`#FFF9F0`) bento cards with ink-black (`#1A0F26`) borders and offset shadows, sunset aurora halftone focal zones (`#200B33` → `#A3206D` → `#FF5033` → `#FF9E22`), Space Grotesk + JetBrains Mono typography, and a persistent 4-tab bottom navigation bar (`Discovery`, `Files`, `Room`, `Settings`).
- **Screen 01 — Device Radar & Discovery:** Orbital radar with glowing SVG connection rays, sticker-style device badges, quick `Auto-Save` toggle tile, and `Same Wi-Fi / LAN` status tile.
- **Screen 02 — File Selection & Staging Hub:** Category filter chips (`Photos`, `Videos`, `Docs`, `Audio`, `Clipboard`), dashed aurora drag-and-drop zone with thumbnail previews, individual remove buttons, live target selector, clipboard paste/beam pane, and chunky golden send CTA.
- **Screen 03 — Active P2P File Transfer:** Circular glowing SVG progress ring, animated sender-to-receiver connection beam, live speed, peak speed, ETA, mini file bar, plus **Pause / Resume** and two-way **Cancel** controls.
- **Screen 04 — Transfer Complete & Feed:** Golden celebration badge on batch completion, 2-column received files bento grid (with image previews, `Auto-Saved` badges, `Save Again`, and mobile `Files` share sheet), text snippet copy cards, quick action tiles (`View Folder`, `Share Link`, `Auto-save`), and `DONE` CTA.
- **Screen 05 — Room Hub & Network Settings:** Sunset aurora QR card with `Copy Room Link`, connected devices sub-tray, chunky `Auto-Save` and **new `Allow Remote Relay`** switches, `Save Folder` configurator, and live measured WebSocket ping latency (`ms ping`).

## [1.7.2] - 2026-12-28
### Changed
- Entering a room code now automatically closes the **Pair Across Different Networks** modal and returns you straight to the radar (with a `Joined Room` toast). Tap the `Room:` button anytime if you need the QR code or invite link again.
- Creating a new room still displays the QR/link for sharing, and automatically closes once the other device connects into the room.

## [1.7.1] - 2026-12-28
### Changed
- Removed advice telling iPhone/Android users to change their global browser Downloads folder in the folder guide modal and README. Mobile guidance now clearly explains the browser sandbox limit vs. native apps (like LocalSend) and points users to **Save to Files** while keeping normal **Downloads** untouched.

## [1.7.0] - 2026-12-28
### Added
- **Direct `OpenTransfer` folder saving (Desktop Chrome/Edge):** Tap **Set OpenTransfer Folder** once to pick `Downloads` (or `Downloads\OpenTransfer`); OpenTransfer persists the directory handle in IndexedDB, auto-creates the `OpenTransfer` subfolder if needed, prevents filename overwrites (`name (1).ext`), and streams completed files straight to disk.
- **iPhone / Android / Firefox folder setup guide & Share button:** Clear in-app guide for setting Safari/Chrome's default download location to an `OpenTransfer` folder (since mobile browser sandboxes block silent subfolder creation), plus a **Save to Files** button using the Web Share API when supported.

## [1.6.1] - 2026-12-28
### Added
- **Auto-download incoming files:** Received files now trigger an automatic browser download immediately upon completion (like LocalSend), with an **Auto-save: ON/OFF** toggle (persisted in `localStorage`) and a **Save Again** fallback button (helpful if mobile Safari requires a manual tap). Text messages remain unchanged for one-click copy.

## [1.6.0] - 2026-12-28
### Added
- **End-to-end encrypted relay (`E2E RELAYED`):** Ephemeral **ECDH `P-256` + AES-256-GCM** encryption via the built-in browser Web Crypto API for all relayed text, metadata (`file-start`, `file-end`, `file-cancel`), and binary chunks (`e2e-chunk`), with FIFO ordered decryption and automatic key resync on peer refresh.
- **OPFS disk streaming:** Free, built-in Origin Private File System streaming inside an inline Web Worker (`SyncAccessHandle` for iOS Safari 15.2+ & desktop browsers, with `createWritable` and RAM fallbacks) to avoid crashing mobile tabs on large files.
- **Memory & storage cleanup:** Clicking **Clear** (and closing/reloading the tab) now calls `URL.revokeObjectURL(...)` and deletes temporary OPFS files immediately; cancelled/stale transfers abort and remove OPFS temp files as well.
- `e2eRelay: true` capability flag in `/api/health`.
- **Practical Limits** section in `README.md`.

## [1.5.0] - 2026-12-28
### Added
- Two-way mid-transfer **Cancel** button on both the sender progress box (`#cancelSendBtn`) and receiver floating banner/card.
- `file-cancel` control message sent over whichever transport is active (WebRTC DataChannel or WebSocket relay fallback).
- Clear red **CANCELLED** progress bar state and toast notifications on the opposite device, plus immediate batch abort without sending `file-end`.

## [1.4.2] - 2026-12-28
### Fixed
- Eliminated infinite cross-network WebRTC reconnect loops by bounding initial attempts (`autoTried` + `connectTimers`), settling cleanly on `RELAYED`, and caching radar DOM signature (`lastRadarSig`).
- Made subsequent sends over an already-settled relay instantaneous.

## [1.4.1] - 2026-12-28
### Added
- Native **Cloudflare Realtime TURN** dynamic credential generation (`CF_TURN_KEY_ID` + `CF_TURN_API_TOKEN`) with in-memory TTL caching and cookie persistence alongside static `TURN_URL` support.
- `turnProvider` field in `/api/health`.

## [1.4.0] - 2026-12-28
### Added
- Pinned top floating incoming-transfer progress banner (`#incomingOverlay`) so mobile receivers always see live transfer progress regardless of scroll position.
- `Cache-Control: no-store` middleware on app shell (`/`, `/static/*`, `/manifest.json`) to prevent stale clients.

### Fixed
- Non-blocking `evict_device` socket cleanup on dead Wi-Fi sockets.
- Tighter `6.5s` stale-peer pruning and `8.0s` idle WebSocket timeout.
- Symmetric `DIRECT LAN` / `DIRECT P2P` detection across iOS Safari and Windows Chrome using `transport.selectedCandidatePairId` and mDNS `.local`/private IP checks.

## [1.3.0] - 2026-12-27
### Added
- Persistent browser `deviceId` deduplication and eviction to stop duplicate "ghost" self entries when switching between Wi-Fi and mobile data.
- Dynamic `lan-hint` room replacement when switching networks.
- Live receiver-side incoming transfer progress bars and aligned route status labels.

## [1.2.0] - 2026-12-27
### Added
- Deterministic WebRTC **Perfect Negotiation** to eliminate simultaneous offer glare.
- Automatic ephemeral WebSocket pass-through relay fallback (`type: "relay"`) for strict NAT/firewall environments.

## [1.0.0] - 2026-12-27
### Added
- Initial release of OpenTransfer: zero-install FastAPI + WebSocket signaling server, PairDrop-style visual radar UI, same-Wi-Fi discovery (IPv4 + IPv6 `/64` + dual-stack IPv4 bridge), 6-digit Room Code & QR pairing, text beaming, multi-file transfers, and PWA manifest.
