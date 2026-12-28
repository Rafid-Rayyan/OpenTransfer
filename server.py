"""Zero-install WebRTC signaling server for OpenTransfer.

Key reliability fixes for same-network discovery:
1. IPv6 /64 prefix normalization: iPhones and Windows PCs on the same Wi-Fi often
   have different IPv6 privacy suffixes (/128) inside the same /64 home prefix.
2. Dual-stack IPv4 bridging (`ipv4` hint from client): fixes the #1 PairDrop bug
   where an iPhone connects over IPv6 while a laptop connects over IPv4 on the
   exact same Wi-Fi network.
3. Roster heartbeat on every `ping` + explicit `refresh` request so waking an
   iPhone from lock screen or switching apps immediately restores peer visibility.
4. Privacy: zero files or messages ever touch or are stored on this server.
"""

from __future__ import annotations

import asyncio
import hashlib
import io
import ipaddress
import json
import os
import re
import secrets
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse, Response
from fastapi.staticfiles import StaticFiles
import httpx
import qrcode

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"

_ROOM_CODE_RE = re.compile(r"^[A-Z0-9]{4,12}$")
_DEVICE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{4,64}$")
STALE_PEER_SECONDS = 14.0
WS_IDLE_TIMEOUT_SECONDS = 18.0

_ADJECTIVES = (
    "Swift", "Neon", "Cobalt", "Amber", "Arctic", "Lunar", "Solar", "Azure",
    "Crisp", "Silver", "Emerald", "Coral", "Velvet", "Sonic", "Rapid", "Nova",
)
_NOUNS = (
    "Falcon", "Otter", "Comet", "Pulse", "Fox", "Harbor", "Spark", "Pine",
    "Wave", "Cedar", "Orbit", "Lynx", "Ridge", "Cloud", "Breeze", "Finch",
)


def _friendly_name(seed: str) -> str:
    h = int(hashlib.sha256(seed.encode("utf-8")).hexdigest()[:8], 16)
    return f"{_ADJECTIVES[h % len(_ADJECTIVES)]} {_NOUNS[(h >> 8) % len(_NOUNS)]}"


def _client_ip(headers: Any, fallback: Optional[str]) -> str:
    """Resolve real client IP behind Vercel / Cloudflare / reverse proxies."""
    for h in ("cf-connecting-ip", "x-real-ip", "x-vercel-forwarded-for"):
        val = (headers.get(h) or "").strip()
        if val:
            return val.split(",")[0].strip()
    xff = (headers.get("x-forwarded-for") or "").strip()
    if xff:
        return xff.split(",")[0].strip()
    return fallback or "unknown"


def _normalize_network_key(ip: Optional[str]) -> Optional[str]:
    """Normalize IPv4/IPv6 to a stable same-Wi-Fi network bucket.

    - IPv4: exact public IP (or private subnet bucket for localhost/LAN tests).
    - IPv6: /64 network prefix so privacy-extension addresses on the same Wi-Fi match.
    """
    if not ip:
        return None
    raw = ip.strip().strip("[]")
    # Strip IPv6 zone ID if present (e.g. fe80::1%eth0)
    if "%" in raw:
        raw = raw.split("%", 1)[0]
    try:
        addr = ipaddress.ip_address(raw)
    except ValueError:
        return None

    # Unwrap IPv4-mapped IPv6 addresses (::ffff:1.2.3.4 -> 1.2.3.4)
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped:
        addr = addr.ipv4_mapped

    if addr.is_loopback or addr.is_private:
        if isinstance(addr, ipaddress.IPv4Address):
            if addr.is_loopback:
                return "v4:local"
            net = ipaddress.ip_network(f"{addr}/24", strict=False)
            return f"v4:{net.network_address}"
        net = ipaddress.ip_network(f"{addr}/64", strict=False)
        return f"v6:{net.network_address}/64"

    if isinstance(addr, ipaddress.IPv4Address):
        return f"v4:{addr}"

    # Public IPv6 -> group by /64 prefix (standard SLAAC Wi-Fi subnet)
    net = ipaddress.ip_network(f"{addr}/64", strict=False)
    return f"v6:{net.network_address}/64"


def _room_hash(prefix: str, key: str) -> str:
    salt = os.environ.get("OT_ROOM_SALT", "opentransfer-v1")
    digest = hashlib.sha256(f"{salt}:{key}".encode("utf-8")).hexdigest()[:16]
    return f"{prefix}:{digest}"


def _valid_ipv4_hint(raw: Optional[str]) -> Optional[str]:
    """Validate optional client-reported public IPv4 used to bridge IPv6<->IPv4 Wi-Fi peers."""
    if not raw:
        return None
    try:
        addr = ipaddress.ip_address(raw.strip())
    except ValueError:
        return None
    if not isinstance(addr, ipaddress.IPv4Address):
        return None
    if addr.is_loopback or addr.is_unspecified or addr.is_link_local or addr.is_private:
        return None
    return str(addr)


def _normalize_room_code(raw: Optional[str]) -> Optional[str]:
    if not raw:
        return None
    cleaned = re.sub(r"[^A-Za-z0-9]", "", raw).upper()
    if _ROOM_CODE_RE.match(cleaned):
        return cleaned
    return None


def _normalize_device_id(raw: Optional[str]) -> str:
    if not raw:
        return ""
    cleaned = raw.strip()
    if _DEVICE_ID_RE.match(cleaned):
        return cleaned
    return ""


_CF_TURN_CACHE: dict[str, Any] = {"expires_at": 0.0, "iceServers": None, "cookie": None}


def _turn_is_configured() -> bool:
    return bool(
        (os.environ.get("CF_TURN_KEY_ID") or "").strip()
        and (os.environ.get("CF_TURN_API_TOKEN") or "").strip()
    ) or bool((os.environ.get("TURN_URL") or "").strip())


def _build_ice_servers() -> list[dict[str, Any]]:
    servers: list[dict[str, Any]] = [
        {"urls": ["stun:stun.l.google.com:19302", "stun:stun1.l.google.com:19302"]},
        {"urls": ["stun:stun.cloudflare.com:3478", "stun:stun.cloudflare.com:443"]},
    ]
    turn_url = (os.environ.get("TURN_URL") or "").strip()
    if turn_url:
        entry: dict[str, Any] = {"urls": [u.strip() for u in turn_url.split(",") if u.strip()]}
        turn_user = (os.environ.get("TURN_USERNAME") or "").strip()
        turn_cred = (os.environ.get("TURN_CREDENTIAL") or "").strip()
        if turn_user:
            entry["username"] = turn_user
        if turn_cred:
            entry["credential"] = turn_cred
        servers.append(entry)
    return servers


async def _get_ice_servers() -> list[dict[str, Any]]:
    """Return ICE servers, generating cached short-lived Cloudflare Realtime TURN credentials when configured."""
    key_id = (os.environ.get("CF_TURN_KEY_ID") or "").strip()
    api_token = (os.environ.get("CF_TURN_API_TOKEN") or "").strip()
    if key_id and api_token:
        now = time.monotonic()
        cached = _CF_TURN_CACHE.get("iceServers")
        if cached and now < float(_CF_TURN_CACHE.get("expires_at") or 0.0):
            return cached
        ttl = 86400
        headers = {
            "Authorization": f"Bearer {api_token}",
            "Content-Type": "application/json",
        }
        cookie = _CF_TURN_CACHE.get("cookie")
        if cookie:
            headers["Cookie"] = str(cookie)
        try:
            async with httpx.AsyncClient(timeout=4.0) as client:
                resp = await client.post(
                    f"https://rtc.live.cloudflare.com/v1/turn/keys/{key_id}/credentials/generate-ice-servers",
                    headers=headers,
                    json={"ttl": ttl},
                )
            set_cookie = resp.headers.get("set-cookie")
            if set_cookie:
                _CF_TURN_CACHE["cookie"] = set_cookie.split(";", 1)[0]
            if resp.status_code in (200, 201):
                data = resp.json()
                ice = data.get("iceServers")
                if isinstance(ice, list) and ice:
                    # Include Google STUN alongside Cloudflare STUN/TURN for redundancy
                    merged = [{"urls": ["stun:stun.l.google.com:19302"]}] + ice
                    _CF_TURN_CACHE["iceServers"] = merged
                    _CF_TURN_CACHE["expires_at"] = now + max(300, ttl - 600)
                    return merged
        except Exception:
            pass
    return _build_ice_servers()


@dataclass
class Peer:
    id: str
    ws: WebSocket
    name: str
    device_kind: str
    os_label: str
    device_id: str = ""
    primary_lan_room: Optional[str] = None
    hint_lan_room: Optional[str] = None
    last_seen: float = field(default_factory=time.monotonic)
    rooms: set[str] = field(default_factory=set)
    lan_rooms: set[str] = field(default_factory=set)

    def public_info(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "deviceId": self.device_id,
            "name": self.name,
            "deviceKind": self.device_kind,
            "os": self.os_label,
        }


class SignalingHub:
    """In-memory WebSocket signaling router (zero message or file persistence)."""

    def __init__(self) -> None:
        self.peers: dict[str, Peer] = {}
        self.rooms: dict[str, set[str]] = {}

    def add_peer(self, peer: Peer, room_ids: list[str]) -> None:
        self.peers[peer.id] = peer
        for room_id in room_ids:
            self.join_room(peer.id, room_id, is_lan=room_id.startswith("lan"))

    def touch_peer(self, peer_id: str) -> None:
        peer = self.peers.get(peer_id)
        if peer:
            peer.last_seen = time.monotonic()

    async def _close_ws_safely(self, ws: WebSocket, code: int = 4001, reason: str = "superseded") -> None:
        try:
            await asyncio.wait_for(ws.close(code=code, reason=reason), timeout=1.0)
        except Exception:
            pass

    async def evict_device(self, device_id: str, exclude_peer_id: Optional[str] = None) -> list[str]:
        """Evict any previous socket from the same browser deviceId without blocking on dead Wi-Fi."""
        if not device_id:
            return []
        affected: list[str] = []
        stale_peers = [
            p for p in list(self.peers.values())
            if p.device_id == device_id and p.id != exclude_peer_id
        ]
        for old in stale_peers:
            affected.extend(self.remove_peer(old.id))
            asyncio.create_task(self._close_ws_safely(old.ws))
        return affected

    def prune_stale(self, now: Optional[float] = None) -> list[str]:
        """Remove peers whose heartbeat stopped (e.g. silent Wi-Fi drop on mobile)."""
        ts = time.monotonic() if now is None else now
        affected: list[str] = []
        stale_ids = [
            pid for pid, p in list(self.peers.items())
            if (ts - p.last_seen) > STALE_PEER_SECONDS
        ]
        for pid in stale_ids:
            affected.extend(self.remove_peer(pid))
        return affected

    def replace_hint_lan_room(self, peer_id: str, new_hint_room: Optional[str]) -> list[str]:
        """Replace a peer's dynamic IPv4 bridge room when switching between Wi-Fi and mobile data."""
        peer = self.peers.get(peer_id)
        if not peer:
            return []
        affected: list[str] = []
        old_hint = peer.hint_lan_room
        if old_hint and old_hint != new_hint_room:
            if old_hint != peer.primary_lan_room:
                self.leave_room(peer_id, old_hint)
            affected.append(old_hint)
        peer.hint_lan_room = new_hint_room
        if new_hint_room and new_hint_room != peer.primary_lan_room:
            self.join_room(peer_id, new_hint_room, is_lan=True)
            affected.append(new_hint_room)
        elif new_hint_room == peer.primary_lan_room and new_hint_room:
            affected.append(new_hint_room)
        return affected

    def join_room(self, peer_id: str, room_id: str, is_lan: bool = False) -> None:
        peer = self.peers.get(peer_id)
        if not peer:
            return
        peer.rooms.add(room_id)
        if is_lan:
            peer.lan_rooms.add(room_id)
        self.rooms.setdefault(room_id, set()).add(peer_id)

    def leave_room(self, peer_id: str, room_id: str) -> None:
        peer = self.peers.get(peer_id)
        if peer:
            peer.rooms.discard(room_id)
            peer.lan_rooms.discard(room_id)
        members = self.rooms.get(room_id)
        if members:
            members.discard(peer_id)
            if not members:
                self.rooms.pop(room_id, None)

    def remove_peer(self, peer_id: str) -> list[str]:
        peer = self.peers.pop(peer_id, None)
        if not peer:
            return []
        affected = list(peer.rooms)
        for room_id in affected:
            members = self.rooms.get(room_id)
            if members:
                members.discard(peer_id)
                if not members:
                    self.rooms.pop(room_id, None)
        return affected

    def visible_peers(self, peer_id: str) -> list[dict[str, Any]]:
        """Return deduplicated peers sharing ANY room (LAN IPv4, LAN IPv6 /64, or code)."""
        me = self.peers.get(peer_id)
        if not me:
            return []
        now = time.monotonic()
        seen: dict[str, dict[str, Any]] = {}
        for room_id in me.rooms:
            is_code = room_id.startswith("code:")
            for other_id in self.rooms.get(room_id, ()):
                if other_id == peer_id:
                    continue
                other = self.peers.get(other_id)
                if not other:
                    continue
                if me.device_id and other.device_id == me.device_id:
                    continue
                same_lan = bool(me.lan_rooms & other.lan_rooms)
                if other_id not in seen:
                    info = other.public_info()
                    info["sameLan"] = same_lan
                    info["viaRoom"] = room_id[5:] if is_code else None
                    info["lastSeenAgoMs"] = max(0, int((now - other.last_seen) * 1000))
                    seen[other_id] = info
                else:
                    if same_lan:
                        seen[other_id]["sameLan"] = True
                    if is_code and not seen[other_id].get("viaRoom"):
                        seen[other_id]["viaRoom"] = room_id[5:]
        return list(seen.values())

    async def send_json(self, peer_id: str, payload: dict[str, Any]) -> bool:
        peer = self.peers.get(peer_id)
        if not peer:
            return False
        try:
            await peer.ws.send_text(json.dumps(payload))
            return True
        except Exception:
            self.remove_peer(peer_id)
            return False

    async def broadcast_room_roster(self, room_ids: list[str] | set[str]) -> None:
        to_notify: set[str] = set()
        for room_id in room_ids:
            to_notify.update(self.rooms.get(room_id, ()))
        for pid in list(to_notify):
            await self.send_json(
                pid,
                {"type": "peers", "peers": self.visible_peers(pid)},
            )


def create_app() -> FastAPI:
    hub = SignalingHub()
    app = FastAPI(title="OpenTransfer", version="3.1.0")
    app.state.hub = hub

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=False,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.middleware("http")
    async def no_cache_app_shell(request, call_next):
        response = await call_next(request)
        path = request.url.path
        if path == "/" or path.startswith("/static/") or path == "/manifest.json":
            response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
            response.headers["Pragma"] = "no-cache"
        return response

    if STATIC_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    @app.get("/", response_class=HTMLResponse)
    async def index():
        return FileResponse(STATIC_DIR / "index.html", media_type="text/html; charset=utf-8")

    @app.get("/manifest.json")
    async def manifest():
        return FileResponse(STATIC_DIR / "manifest.json", media_type="application/manifest+json")

    @app.get("/api/health")
    async def health():
        return {
            "ok": True,
            "app": "OpenTransfer",
            "version": "3.1.0",
            "peers": len(hub.peers),
            "rooms": len(hub.rooms),
            "turnConfigured": _turn_is_configured(),
            "turnProvider": (
                "cloudflare"
                if (os.environ.get("CF_TURN_KEY_ID") or "").strip() and (os.environ.get("CF_TURN_API_TOKEN") or "").strip()
                else ("static" if (os.environ.get("TURN_URL") or "").strip() else "none")
            ),
            "relayEnabled": True,
            "e2eRelay": True,
            "stalePeerSeconds": STALE_PEER_SECONDS,
        }

    @app.get("/api/ice-servers")
    async def ice_servers():
        return {"iceServers": await _get_ice_servers(), "turnConfigured": _turn_is_configured()}

    @app.get("/api/new-room")
    async def new_room():
        code = f"{secrets.randbelow(900000) + 100000:06d}"
        return {"room": code}

    @app.get("/api/qr")
    async def qr_code(url: str):
        if not (url.startswith("http://") or url.startswith("https://")) or len(url) > 512:
            raise HTTPException(status_code=400, detail="Invalid URL")
        qr = qrcode.QRCode(version=None, error_correction=qrcode.constants.ERROR_CORRECT_M, box_size=9, border=3)
        qr.add_data(url)
        qr.make(fit=True)
        img = qr.make_image(fill_color="#0f172a", back_color="#ffffff")
        buf = io.BytesIO()
        img.save(buf, format="PNG")
        return Response(content=buf.getvalue(), media_type="image/png", headers={"Cache-Control": "no-store"})

    @app.websocket("/ws")
    async def ws_endpoint(ws: WebSocket):
        await ws.accept()
        ip = _client_ip(ws.headers, ws.client.host if ws.client else None)
        peer_id = uuid.uuid4().hex[:12]

        q_name = (ws.query_params.get("name") or "").strip()[:32]
        q_device_id = _normalize_device_id(ws.query_params.get("deviceId"))
        q_kind = (ws.query_params.get("kind") or "desktop").strip().lower()
        if q_kind not in {"mobile", "tablet", "desktop"}:
            q_kind = "desktop"
        q_os = (ws.query_params.get("os") or "Device").strip()[:24]
        initial_room = _normalize_room_code(ws.query_params.get("room"))
        ipv4_hint = _valid_ipv4_hint(ws.query_params.get("ipv4"))

        evicted_rooms = hub.prune_stale()
        if q_device_id:
            evicted_rooms.extend(await hub.evict_device(q_device_id))

        lan_rooms: list[str] = []
        primary_key = _normalize_network_key(ip)
        if primary_key:
            primary_lan_room = _room_hash("lan", primary_key)
        else:
            primary_lan_room = _room_hash("lan", f"raw:{ip}")
        lan_rooms.append(primary_lan_room)

        # Dual-stack IPv4 bridge: if client connected via IPv6 but also knows its Wi-Fi IPv4,
        # place it into BOTH buckets so IPv4-only laptops and IPv6 iPhones see each other!
        hint_lan_room: Optional[str] = None
        if ipv4_hint:
            v4_key = _normalize_network_key(ipv4_hint)
            if v4_key:
                hint_lan_room = _room_hash("lan", v4_key)
                if hint_lan_room not in lan_rooms:
                    lan_rooms.append(hint_lan_room)

        initial_rooms = list(lan_rooms)
        if initial_room:
            initial_rooms.append(f"code:{initial_room}")

        peer = Peer(
            id=peer_id,
            ws=ws,
            name=q_name or _friendly_name(peer_id),
            device_kind=q_kind,
            os_label=q_os,
            device_id=q_device_id,
            primary_lan_room=primary_lan_room,
            hint_lan_room=hint_lan_room if hint_lan_room != primary_lan_room else None,
        )
        hub.add_peer(peer, initial_rooms)

        await hub.send_json(
            peer_id,
            {
                "type": "welcome",
                "self": peer.public_info(),
                "room": initial_room,
                "networkBucket": primary_key or "unknown",
                "iceServers": await _get_ice_servers(),
                "turnConfigured": _turn_is_configured(),
                "relayEnabled": True,
            },
        )
        await hub.broadcast_room_roster(list(set(peer.rooms) | set(evicted_rooms)))

        try:
            while True:
                try:
                    raw = await asyncio.wait_for(ws.receive_text(), timeout=WS_IDLE_TIMEOUT_SECONDS)
                except asyncio.TimeoutError:
                    break
                hub.touch_peer(peer_id)
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                mtype = msg.get("type")

                if mtype == "ping":
                    # Prune silent dropouts and reply with pong + fresh peer roster
                    stale_rooms = hub.prune_stale()
                    if stale_rooms:
                        await hub.broadcast_room_roster(stale_rooms)
                    await hub.send_json(
                        peer_id,
                        {
                            "type": "pong",
                            "serverTime": int(time.time() * 1000),
                            "peers": hub.visible_peers(peer_id),
                        },
                    )
                elif mtype == "reconnect":
                    target_id = str(msg.get("to") or "")
                    target = hub.peers.get(target_id)
                    if not target or target_id == peer_id:
                        continue
                    if not (peer.rooms & target.rooms):
                        continue
                    await hub.send_json(
                        target_id,
                        {
                            "type": "reconnect-request",
                            "from": peer_id,
                            "fromPeer": peer.public_info(),
                        },
                    )
                elif mtype == "refresh":
                    stale_rooms = hub.prune_stale()
                    if stale_rooms:
                        await hub.broadcast_room_roster(stale_rooms)
                    await hub.send_json(
                        peer_id,
                        {"type": "peers", "peers": hub.visible_peers(peer_id)},
                    )
                elif mtype == "lan-hint":
                    raw_hint = str(msg.get("ipv4") or "").strip()
                    hint = _valid_ipv4_hint(raw_hint) if raw_hint else None
                    new_hint_room: Optional[str] = None
                    if hint:
                        v4_key = _normalize_network_key(hint)
                        if v4_key:
                            new_hint_room = _room_hash("lan", v4_key)
                    changed_rooms = hub.replace_hint_lan_room(peer_id, new_hint_room)
                    if changed_rooms:
                        await hub.broadcast_room_roster(changed_rooms)
                elif mtype == "rename":
                    new_name = str(msg.get("name", "")).strip()[:32]
                    if new_name:
                        peer.name = new_name
                        await hub.broadcast_room_roster(list(peer.rooms))
                elif mtype == "join-room":
                    code = _normalize_room_code(msg.get("room"))
                    if code:
                        old_rooms = [r for r in peer.rooms if r.startswith("code:")]
                        for r in old_rooms:
                            hub.leave_room(peer_id, r)
                        hub.join_room(peer_id, f"code:{code}", is_lan=False)
                        await hub.send_json(peer_id, {"type": "room-joined", "room": code})
                        await hub.broadcast_room_roster(old_rooms + [f"code:{code}"])
                elif mtype == "leave-room":
                    old_rooms = [r for r in peer.rooms if r.startswith("code:")]
                    for r in old_rooms:
                        hub.leave_room(peer_id, r)
                    await hub.send_json(peer_id, {"type": "room-left"})
                    await hub.broadcast_room_roster(old_rooms + list(peer.lan_rooms))
                elif mtype == "relay":
                    # Transient pass-through relay fallback when strict NAT/firewall blocks direct WebRTC.
                    # Server NEVER stores or logs payload contents — only forwards between paired room peers.
                    target_id = str(msg.get("to") or "")
                    target = hub.peers.get(target_id)
                    if not target or target_id == peer_id:
                        continue
                    if not (peer.rooms & target.rooms):
                        continue
                    await hub.send_json(
                        target_id,
                        {
                            "type": "relay",
                            "from": peer_id,
                            "fromPeer": peer.public_info(),
                            "payload": msg.get("payload"),
                        },
                    )
                elif mtype == "signal":
                    target_id = str(msg.get("to") or "")
                    target = hub.peers.get(target_id)
                    if not target or target_id == peer_id:
                        continue
                    if not (peer.rooms & target.rooms):
                        continue
                    await hub.send_json(
                        target_id,
                        {
                            "type": "signal",
                            "from": peer_id,
                            "fromPeer": peer.public_info(),
                            "signal": msg.get("signal"),
                        },
                    )
        except WebSocketDisconnect:
            pass
        except Exception:
            pass
        finally:
            affected = hub.remove_peer(peer_id)
            if affected:
                await hub.broadcast_room_roster(affected)

    return app


app = create_app()
