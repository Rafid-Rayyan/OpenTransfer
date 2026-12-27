"""Automated tests for OpenTransfer WebRTC signaling server."""

from __future__ import annotations

import sys
from pathlib import Path

from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from server import create_app


def test_health_room_and_qr():
    with TestClient(create_app()) as c:
        h = c.get("/api/health")
        assert h.status_code == 200
        assert h.json()["ok"] is True

        room = c.get("/api/new-room").json()["room"]
        assert len(room) == 6 and room.isdigit()

        qr = c.get("/api/qr?url=https://example.com/?room=123456")
        assert qr.status_code == 200
        assert qr.content[:8] == b"\x89PNG\r\n\x1a\n"

        assert c.get("/api/qr?url=javascript:alert(1)").status_code == 400


def test_same_lan_auto_discovery_and_webrtc_signal_relay():
    with TestClient(create_app()) as c:
        with c.websocket_connect("/ws?name=Phone&kind=mobile&os=iOS") as ws1:
            w1 = ws1.receive_json()
            assert w1["type"] == "welcome"
            p1_id = w1["self"]["id"]
            assert ws1.receive_json()["peers"] == []

            with c.websocket_connect("/ws?name=Laptop&kind=desktop&os=Windows") as ws2:
                w2 = ws2.receive_json()
                p2_id = w2["self"]["id"]

                roster1 = ws1.receive_json()
                roster2 = ws2.receive_json()
                assert len(roster1["peers"]) == 1
                assert roster1["peers"][0]["name"] == "Laptop"
                assert roster1["peers"][0]["sameLan"] is True
                assert len(roster2["peers"]) == 1
                assert roster2["peers"][0]["name"] == "Phone"

                # Relay WebRTC SDP offer strictly between paired peers
                ws1.send_json({"type": "signal", "to": p2_id, "signal": {"sdp": {"type": "offer", "sdp": "v=0"}}})
                relayed = ws2.receive_json()
                assert relayed["type"] == "signal"
                assert relayed["from"] == p1_id
                assert relayed["signal"]["sdp"]["type"] == "offer"


def test_cross_network_room_pairing_isolation():
    with TestClient(create_app()) as c:
        # Different public IPs -> CANNOT see each other until they join the same Room Code
        with c.websocket_connect("/ws?name=Brother", headers={"cf-connecting-ip": "1.1.1.1"}) as ws1, \
             c.websocket_connect("/ws?name=Me", headers={"cf-connecting-ip": "2.2.2.2"}) as ws2:
            ws1.receive_json()
            assert ws1.receive_json()["peers"] == []
            w2 = ws2.receive_json()
            assert ws2.receive_json()["peers"] == []

            ws1.send_json({"type": "join-room", "room": "482910"})
            assert ws1.receive_json()["type"] == "room-joined"
            assert ws1.receive_json()["peers"] == []

            ws2.send_json({"type": "join-room", "room": "482910"})
            assert ws2.receive_json()["type"] == "room-joined"
            r2 = ws2.receive_json()
            r1 = ws1.receive_json()
            assert len(r1["peers"]) == 1 and r1["peers"][0]["sameLan"] is False
            assert len(r2["peers"]) == 1 and r2["peers"][0]["viaRoom"] == "482910"


def test_ipv6_prefix_and_dual_stack_ipv4_same_lan_discovery():
    with TestClient(create_app()) as c:
        # iPhone connects over IPv6 privacy address; laptop connects over IPv4 on SAME Wi-Fi
        with c.websocket_connect(
            "/ws?name=iPhoneV6&ipv4=103.55.44.33",
            headers={"cf-connecting-ip": "2401:4900:abcd:1234:aaaa:bbbb:cccc:1111"},
        ) as ws_phone, c.websocket_connect(
            "/ws?name=LaptopV4",
            headers={"cf-connecting-ip": "103.55.44.33"},
        ) as ws_pc:
            ws_phone.receive_json()
            ws_phone.receive_json()
            ws_pc.receive_json()
            pc_peers = ws_pc.receive_json()["peers"]
            phone_peers = ws_phone.receive_json()["peers"]
            assert any(p["name"] == "iPhoneV6" and p["sameLan"] is True for p in pc_peers)
            assert any(p["name"] == "LaptopV4" and p["sameLan"] is True for p in phone_peers)

        # Two iPhones with different IPv6 /128 suffixes inside the same /64 Wi-Fi subnet
        with c.websocket_connect(
            "/ws?name=Phone1",
            headers={"cf-connecting-ip": "2401:4900:abcd:1234::10"},
        ) as w1, c.websocket_connect(
            "/ws?name=Phone2",
            headers={"cf-connecting-ip": "2401:4900:abcd:1234:feed:face:cafe:9999"},
        ) as w2:
            w1.receive_json()
            w1.receive_json()
            w2.receive_json()
            p2 = w2.receive_json()["peers"]
            assert any(p["name"] == "Phone1" and p["sameLan"] is True for p in p2)


def test_transient_ws_relay_fallback_forwards_between_room_peers():
    with TestClient(create_app()) as c:
        with c.websocket_connect("/ws?name=Sender&room=551122") as s, \
             c.websocket_connect("/ws?name=Receiver&room=551122") as r:
            s.receive_json()
            s.receive_json()
            rw = r.receive_json()
            rid = rw["self"]["id"]
            s.receive_json()
            r.receive_json()

            s.send_json({"type": "relay", "to": rid, "payload": {"type": "text", "text": "hello via relay"}})
            got = r.receive_json()
            assert got["type"] == "relay"
            assert got["payload"] == {"type": "text", "text": "hello via relay"}


def test_device_id_deduplicates_and_evicts_old_socket_on_network_switch():
    with TestClient(create_app()) as c:
        with c.websocket_connect(
            "/ws?name=Laptop&deviceId=dev_laptop_01&room=996904",
            headers={"cf-connecting-ip": "103.55.44.33"},
        ) as laptop, c.websocket_connect(
            "/ws?name=Rayyan&deviceId=dev_phone_01&room=996904",
            headers={"cf-connecting-ip": "103.55.44.33"},
        ) as phone_wifi:
            laptop.receive_json()
            laptop.receive_json()
            phone_wifi.receive_json()
            laptop.receive_json()  # sees phone_wifi
            phone_wifi.receive_json()  # sees laptop

            # Phone switches to 4G (new public IP) and reconnects with SAME deviceId
            # before the old Wi-Fi socket has closed!
            with c.websocket_connect(
                "/ws?name=Rayyan&deviceId=dev_phone_01&room=996904",
                headers={"cf-connecting-ip": "45.120.1.99"},
            ) as phone_4g:
                pw = phone_4g.receive_json()
                new_phone_id = pw["self"]["id"]
                p4_roster = phone_4g.receive_json()["peers"]
                # Phone on 4G MUST see ONLY Laptop — never its own old Wi-Fi ghost!
                assert [p["name"] for p in p4_roster] == ["Laptop"]
                assert p4_roster[0]["sameLan"] is False

                # Laptop MUST see ONLY the new 4G Rayyan (never two Rayyans!)
                lap_roster = laptop.receive_json()["peers"]
                assert len(lap_roster) == 1
                assert lap_roster[0]["id"] == new_phone_id
                assert lap_roster[0]["sameLan"] is False


def test_lan_hint_replacement_and_stale_pruning():
    app = create_app()
    with TestClient(app) as c:
        with c.websocket_connect(
            "/ws?name=Laptop&deviceId=dev_pc_02&room=111222",
            headers={"cf-connecting-ip": "103.55.44.33"},
        ) as laptop, c.websocket_connect(
            "/ws?name=Phone&deviceId=dev_ph_02&room=111222&ipv4=103.55.44.33",
            headers={"cf-connecting-ip": "2401:4900::1"},
        ) as phone:
            laptop.receive_json()
            laptop.receive_json()
            phone.receive_json()
            lap_initial = laptop.receive_json()["peers"]
            phone.receive_json()
            assert lap_initial[0]["sameLan"] is True

            # Phone switches off Wi-Fi and clears its IPv4 hint
            phone.send_json({"type": "lan-hint", "ipv4": ""})
            phone.send_json({"type": "refresh"})
            msg = laptop.receive_json()
            assert msg["peers"][0]["sameLan"] is False

            # Simulate silent heartbeat timeout on phone
            phone_peer = next(p for p in app.state.hub.peers.values() if p.name == "Phone")
            phone_peer.last_seen -= 60.0
            laptop.send_json({"type": "ping"})
            after = None
            for _ in range(3):
                m = laptop.receive_json()
                if m.get("type") == "pong":
                    after = m["peers"]
                    break
            assert after == []


def test_no_cache_headers_and_version_140():
    with TestClient(create_app()) as c:
        r_root = c.get("/")
        assert r_root.status_code == 200
        assert "no-store" in r_root.headers.get("cache-control", "")
        assert "incomingOverlay" in r_root.text
        assert "?v=2.0.0" in r_root.text

        r_js = c.get("/static/app.js")
        assert r_js.status_code == 200
        assert "no-store" in r_js.headers.get("cache-control", "")

        h = c.get("/api/health").json()
        assert h["version"] == "2.0.0"
        assert h["e2eRelay"] is True
        assert h["stalePeerSeconds"] == 6.5


def test_non_blocking_evict_on_dead_socket():
    import asyncio
    from server import SignalingHub, Peer

    class StuckWS:
        async def close(self, code=4001, reason=""):
            await asyncio.sleep(5)

    async def run():
        hub = SignalingHub()
        old = Peer(id="old1", ws=StuckWS(), name="Rayyan", device_kind="mobile", os_label="iOS", device_id="dev_same")
        hub.add_peer(old, ["lan:abc", "code:996904"])
        affected = await asyncio.wait_for(hub.evict_device("dev_same"), timeout=0.5)
        assert "old1" not in hub.peers
        assert "code:996904" in affected

    asyncio.run(run())


def test_cloudflare_turn_dynamic_credentials_and_caching(monkeypatch):
    import server

    calls = []

    class FakeResp:
        status_code = 201
        headers = {"set-cookie": "cf_turn=abc; Path=/"}

        def json(self):
            return {
                "iceServers": [
                    {
                        "urls": ["turn:turn.cloudflare.com:3478?transport=udp"],
                        "username": "dyn_user",
                        "credential": "dyn_cred",
                    }
                ]
            }

    class FakeAsyncClient:
        def __init__(self, timeout=None):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def post(self, url, headers=None, json=None):
            calls.append((url, headers, json))
            return FakeResp()

    monkeypatch.setenv("CF_TURN_KEY_ID", "cf_key_test")
    monkeypatch.setenv("CF_TURN_API_TOKEN", "cf_tok_test")
    server._CF_TURN_CACHE.update({"expires_at": 0.0, "iceServers": None, "cookie": None})


def test_e2e_relay_envelopes_forwarded_opaque():
    with TestClient(create_app()) as c:
        with c.websocket_connect("/ws?name=Alice&room=778899") as a, \
             c.websocket_connect("/ws?name=Bob&room=778899") as b:
            a.receive_json()
            a.receive_json()
            bw = b.receive_json()
            bid = bw["self"]["id"]
            a.receive_json()
            b.receive_json()

            envelopes = [
                {"type": "e2e-pub", "kid": "abcd1234", "pub": {"kty": "EC", "crv": "P-256", "x": "aa", "y": "bb"}, "reply": True},
                {"type": "e2e-enc", "kid": "abcd1234", "iv": "MTIzNDU2Nzg5MDEy", "ct": "Y2lwaGVydGV4dA=="},
                {"type": "e2e-chunk", "id": "f1", "kid": "abcd1234", "iv": "MTIzNDU2Nzg5MDEy", "ct": "Y2h1bms="},
            ]
            for env in envelopes:
                a.send_json({"type": "relay", "to": bid, "payload": env})
            got = [b.receive_json()["payload"] for _ in envelopes]
            assert got == envelopes
    monkeypatch.setattr(server.httpx, "AsyncClient", FakeAsyncClient)

    with TestClient(server.create_app()) as c:
        h = c.get("/api/health").json()
        assert h["turnConfigured"] is True
        assert h["turnProvider"] == "cloudflare"

        r1 = c.get("/api/ice-servers").json()
        r2 = c.get("/api/ice-servers").json()
        assert len(calls) == 1  # cached!
        assert any(s.get("username") == "dyn_user" for s in r1["iceServers"])
        assert r1["iceServers"] == r2["iceServers"]

    server._CF_TURN_CACHE.update({"expires_at": 0.0, "iceServers": None, "cookie": None})


def test_e2e_relay_envelopes_forwarded_opaque():
    with TestClient(create_app()) as c:
        with c.websocket_connect("/ws?name=Alice&room=778899") as a, \
             c.websocket_connect("/ws?name=Bob&room=778899") as b:
            a.receive_json()
            a.receive_json()
            bw = b.receive_json()
            bid = bw["self"]["id"]
            a.receive_json()
            b.receive_json()

            envelopes = [
                {"type": "e2e-pub", "kid": "abcd1234", "pub": {"kty": "EC", "crv": "P-256", "x": "aa", "y": "bb"}, "reply": True},
                {"type": "e2e-enc", "kid": "abcd1234", "iv": "MTIzNDU2Nzg5MDEy", "ct": "Y2lwaGVydGV4dA=="},
                {"type": "e2e-chunk", "id": "f1", "kid": "abcd1234", "iv": "MTIzNDU2Nzg5MDEy", "ct": "Y2h1bms="},
            ]
            for env in envelopes:
                a.send_json({"type": "relay", "to": bid, "payload": env})
            got = [b.receive_json()["payload"] for _ in envelopes]
            assert got == envelopes
