(() => {
  "use strict";

  const CHUNK_SIZE = 48 * 1024; // Safe for BOTH WebRTC DataChannel & WS base64 relay
  const LAN_CONNECT_TIMEOUT_MS = 3500;
  const REMOTE_CONNECT_TIMEOUT_MS = 2200;
  const PING_INTERVAL_MS = 2500;
  const PONG_TIMEOUT_MS = 5000;
  const INCOMING_STALE_MS = 18000;
  const DONE_BANNER_HOLD_MS = 2800;
  const HAS_E2E = Boolean(window.crypto && crypto.subtle);
  const OPFS_DIR = "opentransfer-tmp";
  const HAS_DIR_PICKER = typeof window.showDirectoryPicker === "function";
  const IDB_NAME = "opentransfer-prefs";
  const IDB_STORE = "handles";
  const IDB_DIR_KEY = "saveDir";

  function openPrefsDb() {
    return new Promise((resolve, reject) => {
      try {
        const req = indexedDB.open(IDB_NAME, 1);
        req.onupgradeneeded = () => {
          if (!req.result.objectStoreNames.contains(IDB_STORE)) {
            req.result.createObjectStore(IDB_STORE);
          }
        };
        req.onsuccess = () => resolve(req.result);
        req.onerror = () => reject(req.error);
      } catch (e) {
        reject(e);
      }
    });
  }

  async function idbGetDirHandle() {
    try {
      const db = await openPrefsDb();
      return await new Promise((resolve) => {
        const tx = db.transaction(IDB_STORE, "readonly");
        const req = tx.objectStore(IDB_STORE).get(IDB_DIR_KEY);
        req.onsuccess = () => resolve(req.result || null);
        req.onerror = () => resolve(null);
      });
    } catch {
      return null;
    }
  }

  async function idbSetDirHandle(handle) {
    try {
      const db = await openPrefsDb();
      await new Promise((resolve) => {
        const tx = db.transaction(IDB_STORE, "readwrite");
        tx.objectStore(IDB_STORE).put(handle, IDB_DIR_KEY);
        tx.oncomplete = () => resolve();
        tx.onerror = () => resolve();
      });
    } catch {}
  }

  async function idbClearDirHandle() {
    try {
      const db = await openPrefsDb();
      await new Promise((resolve) => {
        const tx = db.transaction(IDB_STORE, "readwrite");
        tx.objectStore(IDB_STORE).delete(IDB_DIR_KEY);
        tx.oncomplete = () => resolve();
        tx.onerror = () => resolve();
      });
    } catch {}
  }

  // ---------- Free OPFS Disk Streaming (Worker + SyncAccessHandle for iOS Safari & Desktop) ----------
  const OPFS_WORKER_SRC = `
    "use strict";
    const DIR_NAME = "${OPFS_DIR}";
    const writers = new Map();
    let dirPromise = null;
    let queue = Promise.resolve();

    async function getDir() {
      if (!dirPromise) {
        dirPromise = (async () => {
          const root = await navigator.storage.getDirectory();
          return await root.getDirectoryHandle(DIR_NAME, { create: true });
        })();
      }
      return dirPromise;
    }

    async function closeWriter(entry, removeFile) {
      if (!entry) return;
      try {
        if (entry.mode === "sync") {
          entry.handle.flush();
          entry.handle.close();
        } else {
          if (removeFile) await entry.handle.abort();
          else await entry.handle.close();
        }
      } catch {}
      if (removeFile && entry.opfsName) {
        try {
          const dir = await getDir();
          await dir.removeEntry(entry.opfsName);
        } catch {}
      }
    }

    async function handle(msg) {
      if (msg.cmd === "init") {
        try {
          const dir = await getDir();
          // Clean up stale temp files left by previous crashed/closed tabs
          const stale = [];
          for await (const [name] of dir.entries()) stale.push(name);
          for (const name of stale) {
            try { await dir.removeEntry(name); } catch {}
          }
          // Probe write support once (prefers SyncAccessHandle for iOS Safari!)
          const probeName = "_probe_" + Date.now() + ".bin";
          const fh = await dir.getFileHandle(probeName, { create: true });
          if (typeof fh.createSyncAccessHandle === "function") {
            const sh = await fh.createSyncAccessHandle();
            sh.flush();
            sh.close();
          } else if (typeof fh.createWritable === "function") {
            const w = await fh.createWritable();
            await w.close();
          } else {
            await dir.removeEntry(probeName);
            self.postMessage({ cmd: "ready", ok: false });
            return;
          }
          await dir.removeEntry(probeName);
          self.postMessage({ cmd: "ready", ok: true });
        } catch (err) {
          self.postMessage({ cmd: "ready", ok: false, error: String(err) });
        }
        return;
      }

      if (msg.cmd === "open") {
        try {
          const dir = await getDir();
          const safeName = msg.opfsName;
          const fh = await dir.getFileHandle(safeName, { create: true });
          if (typeof fh.createSyncAccessHandle === "function") {
            const sh = await fh.createSyncAccessHandle();
            sh.truncate(0);
            writers.set(msg.id, { mode: "sync", handle: sh, opfsName: safeName, offset: 0 });
          } else {
            const w = await fh.createWritable();
            writers.set(msg.id, { mode: "writable", handle: w, opfsName: safeName, offset: 0 });
          }
          self.postMessage({ cmd: "opened", id: msg.id, ok: true, opfsName: safeName });
        } catch (err) {
          self.postMessage({ cmd: "error", id: msg.id, error: String(err) });
        }
        return;
      }

      if (msg.cmd === "write") {
        const entry = writers.get(msg.id);
        if (!entry) return;
        try {
          const view = new Uint8Array(msg.buf);
          if (entry.mode === "sync") {
            entry.handle.write(view, { at: entry.offset });
          } else {
            await entry.handle.write(view);
          }
          entry.offset += view.byteLength;
        } catch (err) {
          writers.delete(msg.id);
          await closeWriter(entry, true);
          self.postMessage({ cmd: "error", id: msg.id, error: String(err) });
        }
        return;
      }

      if (msg.cmd === "close") {
        const entry = writers.get(msg.id);
        writers.delete(msg.id);
        if (!entry) {
          self.postMessage({ cmd: "closed", id: msg.id, ok: false });
          return;
        }
        await closeWriter(entry, false);
        self.postMessage({ cmd: "closed", id: msg.id, ok: true, opfsName: entry.opfsName });
        return;
      }

      if (msg.cmd === "abort") {
        const entry = writers.get(msg.id);
        writers.delete(msg.id);
        await closeWriter(entry, true);
        if (!entry && msg.opfsName) {
          try {
            const dir = await getDir();
            await dir.removeEntry(msg.opfsName);
          } catch {}
        }
        return;
      }

      if (msg.cmd === "delete" && msg.opfsName) {
        try {
          const dir = await getDir();
          await dir.removeEntry(msg.opfsName);
        } catch {}
      }
    }

    self.onmessage = (ev) => {
      const msg = ev.data;
      queue = queue.then(() => handle(msg)).catch(() => {});
    };
  `;

  function createOpfsStore() {
    let worker = null;
    let available = false;
    let initDone = false;
    const closeWaiters = new Map();
    const errorHandlers = new Map();

    try {
      if (
        navigator.storage &&
        typeof navigator.storage.getDirectory === "function" &&
        typeof Worker === "function"
      ) {
        const blob = new Blob([OPFS_WORKER_SRC], { type: "text/javascript" });
        const workerUrl = URL.createObjectURL(blob);
        worker = new Worker(workerUrl);
        URL.revokeObjectURL(workerUrl);
        worker.onmessage = (ev) => {
          const msg = ev.data || {};
          if (msg.cmd === "ready") {
            available = Boolean(msg.ok);
            initDone = true;
          } else if (msg.cmd === "closed") {
            const res = closeWaiters.get(msg.id);
            closeWaiters.delete(msg.id);
            errorHandlers.delete(msg.id);
            if (res) res(msg);
          } else if (msg.cmd === "error") {
            const errFn = errorHandlers.get(msg.id);
            errorHandlers.delete(msg.id);
            const res = closeWaiters.get(msg.id);
            closeWaiters.delete(msg.id);
            if (res) res({ ok: false, error: msg.error });
            if (errFn) errFn(msg.error || "Storage write failed");
          }
        };
        worker.onerror = () => {
          available = false;
          initDone = true;
        };
        worker.postMessage({ cmd: "init" });
      } else {
        initDone = true;
      }
    } catch {
      available = false;
      initDone = true;
    }

    return {
      isAvailable: () => Boolean(worker && initDone && available),
      open(id, onError) {
        if (!worker || !available) return null;
        const safeId = String(id).replace(/[^A-Za-z0-9_-]/g, "").slice(0, 32) || "xfer";
        const opfsName = `${safeId}_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 6)}.bin`;
        if (onError) errorHandlers.set(id, onError);
        worker.postMessage({ cmd: "open", id, opfsName });
        return opfsName;
      },
      write(id, arrayBuf) {
        if (!worker) return false;
        worker.postMessage({ cmd: "write", id, buf: arrayBuf }, [arrayBuf]);
        return true;
      },
      close(id) {
        return new Promise((resolve) => {
          if (!worker) return resolve({ ok: false });
          closeWaiters.set(id, resolve);
          worker.postMessage({ cmd: "close", id });
        });
      },
      abort(id, opfsName) {
        errorHandlers.delete(id);
        const res = closeWaiters.get(id);
        closeWaiters.delete(id);
        if (res) res({ ok: false, aborted: true });
        if (worker) worker.postMessage({ cmd: "abort", id, opfsName: opfsName || "" });
      },
      deleteFile(opfsName) {
        if (worker && opfsName) worker.postMessage({ cmd: "delete", opfsName });
      },
      async getFileBlob(opfsName, fileName, mime) {
        const root = await navigator.storage.getDirectory();
        const dir = await root.getDirectoryHandle(OPFS_DIR);
        const fh = await dir.getFileHandle(opfsName);
        const diskFile = await fh.getFile();
        return new File([diskFile], fileName, { type: mime || "application/octet-stream" });
      },
    };
  }

  const opfsStore = createOpfsStore();

  let myEcdhPromise = null;
  async function getMyEcdh() {
    if (!HAS_E2E) return null;
    if (!myEcdhPromise) {
      myEcdhPromise = (async () => {
        const keyPair = await crypto.subtle.generateKey(
          { name: "ECDH", namedCurve: "P-256" },
          false,
          ["deriveKey"]
        );
        const pubJwk = await crypto.subtle.exportKey("jwk", keyPair.publicKey);
        const raw = new TextEncoder().encode(`${pubJwk.x}.${pubJwk.y}`);
        const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", raw));
        const kid = Array.from(digest.slice(0, 4)).map((b) => b.toString(16).padStart(2, "0")).join("");
        return { keyPair, pubJwk, kid };
      })();
    }
    return myEcdhPromise;
  }

  const ua = navigator.userAgent || "";
  const isIOS = /iPhone|iPad|iPod/i.test(ua);
  const isAndroid = /Android/i.test(ua);
  const deviceKind = isIOS || isAndroid ? "mobile" : /iPad/i.test(ua) ? "tablet" : "desktop";
  const osLabel = isIOS ? "iOS" : isAndroid ? "Android" : /Win/i.test(ua) ? "Windows" : /Mac/i.test(ua) ? "macOS" : "Linux";

  function getOrCreateDeviceId() {
    const valid = (v) => v && /^[A-Za-z0-9_-]{4,64}$/.test(v);
    try {
      const fromLocal = localStorage.getItem("ot_device_id");
      if (valid(fromLocal)) return fromLocal;
    } catch {}
    try {
      const fromSession = sessionStorage.getItem("ot_device_id");
      if (valid(fromSession)) return fromSession;
    } catch {}
    const rand = (window.crypto && crypto.randomUUID)
      ? crypto.randomUUID().replace(/-/g, "")
      : `${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 12)}`;
    const id = `dev_${rand.slice(0, 28)}`;
    try { localStorage.setItem("ot_device_id", id); } catch {}
    try { sessionStorage.setItem("ot_device_id", id); } catch {}
    return id;
  }

  const deviceId = getOrCreateDeviceId();

  const state = {
    ws: null,
    wsRetry: 0,
    reconnectTimer: null,
    pingTimer: null,
    lastPongAt: 0,
    self: null,
    peers: [],
    publicIpv4: null,
    ipv4CheckSeq: 0,
    iceServers: [{ urls: ["stun:stun.l.google.com:19302"] }],
    turnConfigured: false,
    room: new URLSearchParams(location.search).get("room") || null,
    selectedPeerId: null,
    pcs: new Map(),           // peerId -> RTCPeerConnection
    dcs: new Map(),           // peerId -> RTCDataChannel
    makingOffer: new Map(),   // peerId -> bool (Perfect Negotiation)
    pendingIce: new Map(),    // peerId -> RTCIceCandidateInit[]
    connTypes: new Map(),     // peerId -> "lan" | "p2p" | "relay" | "connecting"
    autoTried: new Set(),     // peerIds already attempted via direct WebRTC (stops infinite loops!)
    connectTimers: new Map(), // peerId -> timeout ID for bounding initial WebRTC attempt
    lastRadarSig: "",         // prevents unnecessary DOM thrashing every 2.5s pong
    sameLanByPeer: new Map(), // peerId -> bool (detect Wi-Fi <-> Mobile flips)
    incomingFiles: new Map(), // transferId -> active incoming state
    incomingEls: new Map(),   // transferId -> { overlay, card } UI refs
    cancelledOutgoing: new Set(), // transferIds cancelled by sender or receiver
    activeOutgoing: null,     // { id, peerId, name, transport }
    cancelBatch: false,
    relayKeys: new Map(),     // peerId -> { key: CryptoKey, peerKid: string }
    relayKeyWaiters: new Map(), // peerId -> Array<resolve>
    relayPubSent: new Set(),  // peerIds we sent e2e-pub to
    relayRecvQueue: new Map(), // peerId -> Promise (strict FIFO decrypt order)
    autoDownload: (() => {
      try {
        const v = localStorage.getItem("ot_auto_download");
        return v === null ? true : v === "1";
      } catch {
        return true;
      }
    })(),
    saveDirHandle: null,
    saveDirPerm: "none", // "none" | "prompt" | "granted"
    pendingJoinClose: false,
    autoCloseOnRoomPeer: false,
    received: [],
  };

  const $ = (id) => document.getElementById(id);
  const sigDot = $("sigDot");
  const sigStatus = $("sigStatus");
  const selfAvatar = $("selfAvatar");
  const selfNameLabel = $("selfNameLabel");
  const selfNameChip = $("selfNameChip");
  const selfScopeLabel = $("selfScopeLabel");
  const peersLayer = $("peersLayer");
  const emptyHint = $("emptyHint");
  const sendPanel = $("sendPanel");
  const targetName = $("targetName");
  const targetConnBadge = $("targetConnBadge");
  const closeSendPanel = $("closeSendPanel");
  const msgInput = $("msgInput");
  const sendMsgBtn = $("sendMsgBtn");
  const filePicker = $("filePicker");
  const transferBox = $("transferBox");
  const transferLabel = $("transferLabel");
  const transferPct = $("transferPct");
  const transferFill = $("transferFill");
  const transferMeta = $("transferMeta");
  const cancelSendBtn = $("cancelSendBtn");
  const incomingCard = $("incomingCard");
  const incomingCount = $("incomingCount");
  const incomingList = $("incomingList");
  const incomingOverlay = $("incomingOverlay");
  const incomingOverlayList = $("incomingOverlayList");
  const recvCount = $("recvCount");
  const recvList = $("recvList");
  const saveFolderBtn = $("saveFolderBtn");
  const folderModal = $("folderModal");
  const chooseFolderModalBtn = $("chooseFolderModalBtn");
  const forgetFolderBtn = $("forgetFolderBtn");
  const autoSaveBtn = $("autoSaveBtn");
  const clearRecvBtn = $("clearRecvBtn");
  const rescanBtn = $("rescanBtn");
  const roomBtn = $("roomBtn");
  const roomChipLabel = $("roomChipLabel");
  const roomModal = $("roomModal");
  const activeRoomPane = $("activeRoomPane");
  const joinRoomPane = $("joinRoomPane");
  const roomCodeBig = $("roomCodeBig");
  const roomQrImg = $("roomQrImg");
  const roomShareUrl = $("roomShareUrl");
  const copyRoomLinkBtn = $("copyRoomLinkBtn");
  const leaveRoomBtn = $("leaveRoomBtn");
  const createRoomBtn = $("createRoomBtn");
  const joinForm = $("joinForm");
  const joinCodeInput = $("joinCodeInput");
  const renameBtn = $("renameBtn");
  const toastStack = $("toastStack");

  function toast(msg, type = "info") {
    const el = document.createElement("div");
    el.className = `toast ${type}`;
    el.textContent = msg;
    toastStack.appendChild(el);
    setTimeout(() => el.remove(), 3200);
  }

  function formatBytes(b) {
    if (!b || b < 0) return "0 B";
    const u = ["B", "KB", "MB", "GB"];
    const i = Math.min(u.length - 1, Math.floor(Math.log(b) / Math.log(1024)));
    return `${(b / Math.pow(1024, i)).toFixed(i === 0 ? 0 : 1)} ${u[i]}`;
  }

  function formatEta(seconds) {
    if (!Number.isFinite(seconds) || seconds < 0) return "";
    if (seconds < 1) return "<1s left";
    if (seconds < 60) return `~${Math.ceil(seconds)}s left`;
    const m = Math.floor(seconds / 60);
    const s = Math.ceil(seconds % 60);
    return `~${m}m ${s}s left`;
  }

  function arrayBufferToBase64(buf) {
    const bytes = new Uint8Array(buf);
    let bin = "";
    const step = 0x8000;
    for (let i = 0; i < bytes.length; i += step) {
      bin += String.fromCharCode.apply(null, bytes.subarray(i, i + step));
    }
    return btoa(bin);
  }

  function base64ToUint8Array(b64) {
    const bin = atob(b64);
    const out = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
    return out;
  }

  function isPolite(peerId) {
    return Boolean(state.self && state.self.id < peerId);
  }

  function routeDisplay(status) {
    switch (status) {
      case "lan": return { cls: "lan", label: "DIRECT LAN" };
      case "p2p": return { cls: "p2p", label: "DIRECT P2P" };
      case "relay": return { cls: "relay", label: HAS_E2E ? "E2E RELAYED" : "RELAYED" };
      case "connecting": return { cls: "connecting", label: "CONNECTING…" };
      case "wifi": return { cls: "wifi", label: "SAME WI-FI" };
      case "remote":
      default: return { cls: "remote", label: "REMOTE" };
    }
  }

  function getPeerStatus(peer) {
    if (!peer) return "remote";
    const dc = state.dcs.get(peer.id);
    if (dc && dc.readyState === "open") {
      const verified = state.connTypes.get(peer.id);
      if (verified === "relay") return "relay";
      // Keep Windows Chrome & iOS Safari 100% consistent: any open non-relay WebRTC
      // link between two same-Wi-Fi peers is DIRECT LAN on both screens.
      if (verified === "lan" || peer.sameLan) return "lan";
      return "p2p";
    }
    const ct = state.connTypes.get(peer.id);
    if (ct === "relay") return "relay";
    if (ct === "connecting") return "connecting";
    return peer.sameLan ? "wifi" : "remote";
  }

  function clearConnectTimer(peerId) {
    const t = state.connectTimers.get(peerId);
    if (t) {
      clearTimeout(t);
      state.connectTimers.delete(peerId);
    }
  }

  function settlePeerOnRelay(peerId, notifyPeer = true) {
    clearConnectTimer(peerId);
    const dc = state.dcs.get(peerId);
    if (dc && dc.readyState === "open") return;
    if (dc) {
      try { dc.onopen = null; dc.onmessage = null; dc.onclose = null; dc.close(); } catch {}
      state.dcs.delete(peerId);
    }
    const pc = state.pcs.get(peerId);
    if (pc) {
      try { pc.onicecandidate = null; pc.onnegotiationneeded = null; pc.ondatachannel = null; pc.onconnectionstatechange = null; pc.close(); } catch {}
      state.pcs.delete(peerId);
    }
    state.makingOffer.delete(peerId);
    state.pendingIce.delete(peerId);
    state.autoTried.add(peerId);
    state.connTypes.set(peerId, "relay");
    if (notifyPeer && state.ws && state.ws.readyState === WebSocket.OPEN) {
      try {
        sendRelayRaw(peerId, { type: "route-hint", mode: "relay" });
      } catch {}
      // Proactively warm up E2E AES-256-GCM relay key so first send is instant
      if (HAS_E2E && !state.relayKeys.has(peerId)) {
        sendRelayPub(peerId, true).catch(() => {});
      }
    }
    renderRadar();
    updateSelectedConnBadge();
  }

  function clearRelayCrypto(peerId) {
    state.relayKeys.delete(peerId);
    state.relayPubSent.delete(peerId);
    state.relayRecvQueue.delete(peerId);
    const waiters = state.relayKeyWaiters.get(peerId);
    if (waiters) {
      state.relayKeyWaiters.delete(peerId);
      for (const resolve of waiters) resolve(null);
    }
  }

  function teardownPeer(peerId, resetAutoTried = false) {
    clearConnectTimer(peerId);
    clearRelayCrypto(peerId);
    const dc = state.dcs.get(peerId);
    if (dc) {
      try { dc.onopen = null; dc.onmessage = null; dc.onclose = null; dc.close(); } catch {}
      state.dcs.delete(peerId);
    }
    const pc = state.pcs.get(peerId);
    if (pc) {
      try { pc.onicecandidate = null; pc.onnegotiationneeded = null; pc.ondatachannel = null; pc.onconnectionstatechange = null; pc.close(); } catch {}
      state.pcs.delete(peerId);
    }
    state.makingOffer.delete(peerId);
    state.pendingIce.delete(peerId);
    state.connTypes.delete(peerId);
    if (resetAutoTried) {
      state.autoTried.delete(peerId);
    }
  }

  function teardownAllPeers() {
    for (const pid of Array.from(new Set([...state.pcs.keys(), ...state.dcs.keys(), ...state.connTypes.keys(), ...state.autoTried]))) {
      teardownPeer(pid, true);
    }
    state.sameLanByPeer.clear();
  }

  function deviceSvg(kind) {
    const NS = "http://www.w3.org/2000/svg";
    const svg = document.createElementNS(NS, "svg");
    svg.setAttribute("viewBox", "0 0 24 24");
    svg.setAttribute("fill", "none");
    svg.setAttribute("stroke", "currentColor");
    svg.setAttribute("stroke-width", "2");
    if (kind === "mobile" || kind === "tablet") {
      const r = document.createElementNS(NS, "rect");
      r.setAttribute("x", "6"); r.setAttribute("y", "2");
      r.setAttribute("width", "12"); r.setAttribute("height", "20"); r.setAttribute("rx", "2.5");
      svg.appendChild(r);
    } else {
      const r = document.createElementNS(NS, "rect");
      r.setAttribute("x", "2"); r.setAttribute("y", "3");
      r.setAttribute("width", "20"); r.setAttribute("height", "14"); r.setAttribute("rx", "2");
      const l = document.createElementNS(NS, "line");
      l.setAttribute("x1", "8"); l.setAttribute("y1", "21"); l.setAttribute("x2", "16"); l.setAttribute("y2", "21");
      svg.appendChild(r); svg.appendChild(l);
    }
    return svg;
  }

  async function detectPublicIpv4(forceSend = false) {
    const seq = ++state.ipv4CheckSeq;
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), 2500);
    let found = null;
    try {
      const res = await fetch("https://api4.ipify.org?format=json", {
        signal: ctrl.signal,
        cache: "no-store",
      });
      if (res.ok) {
        const data = await res.json();
        if (data && typeof data.ip === "string" && /^\d{1,3}(\.\d{1,3}){3}$/.test(data.ip)) {
          found = data.ip;
        }
      }
    } catch {
      found = null;
    } finally {
      clearTimeout(timer);
    }
    if (seq !== state.ipv4CheckSeq) return found;
    const changed = found !== state.publicIpv4;
    state.publicIpv4 = found;
    if ((changed || forceSend) && state.ws && state.ws.readyState === WebSocket.OPEN) {
      state.ws.send(JSON.stringify({ type: "lan-hint", ipv4: found || "" }));
    }
    return found;
  }

  function applyPeers(rawPeers) {
    const myId = state.self ? state.self.id : null;
    const filtered = (Array.isArray(rawPeers) ? rawPeers : []).filter((p) => {
      if (!p || !p.id) return false;
      if (myId && p.id === myId) return false;
      if (p.deviceId && p.deviceId === deviceId) return false;
      return true;
    });

    // Deduplicate strictly by deviceId so a reconnecting device never appears twice
    const seenDev = new Set();
    const deduped = [];
    for (const p of filtered) {
      if (p.deviceId) {
        if (seenDev.has(p.deviceId)) continue;
        seenDev.add(p.deviceId);
      }
      deduped.push(p);
    }

    const activeIds = new Set(deduped.map((p) => p.id));

    for (const pid of Array.from(state.sameLanByPeer.keys())) {
      if (!activeIds.has(pid)) {
        teardownPeer(pid, true);
        state.sameLanByPeer.delete(pid);
      }
    }

    // Detect Wi-Fi <-> Mobile flips on existing peers & notify clearly
    for (const p of deduped) {
      const prevLan = state.sameLanByPeer.get(p.id);
      if (prevLan !== undefined && prevLan !== Boolean(p.sameLan)) {
        teardownPeer(p.id, true);
        if (!p.sameLan && p.viaRoom) {
          toast(`${p.name} left your Wi-Fi (still paired via Room ${p.viaRoom})`, "info");
        } else if (p.sameLan) {
          toast(`${p.name} is on your Wi-Fi!`, "ok");
        }
      }
      state.sameLanByPeer.set(p.id, Boolean(p.sameLan));
    }

    state.peers = deduped;
    updateRoomUI();
    renderRadar();
    updateSelectedConnBadge();

    if (
      state.autoCloseOnRoomPeer &&
      state.room &&
      !roomModal.classList.contains("hidden") &&
      deduped.some((p) => p.viaRoom === state.room)
    ) {
      state.autoCloseOnRoomPeer = false;
      roomModal.classList.add("hidden");
      toast(`Connected in Room ${state.room}!`, "ok");
    }

    if (state.selectedPeerId && !activeIds.has(state.selectedPeerId)) {
      state.selectedPeerId = null;
      sendPanel.classList.add("hidden");
    }

    // Attempt direct WebRTC ONCE per peer per network state (prevents infinite reconnect loops!)
    for (const p of deduped) {
      if (state.autoTried.has(p.id) || state.connTypes.get(p.id) === "relay" || state.pcs.has(p.id)) {
        continue;
      }
      // Deterministic initiator (impolite peer) avoids simultaneous offer glare!
      if (state.self && state.self.id > p.id) {
        state.autoTried.add(p.id);
        initiateDirectConnection(p.id);
      }
    }
  }

  function stopPingTimer() {
    if (state.pingTimer) {
      clearInterval(state.pingTimer);
      state.pingTimer = null;
    }
  }

  function connect(resetNetworkHint = false) {
    if (state.reconnectTimer) {
      clearTimeout(state.reconnectTimer);
      state.reconnectTimer = null;
    }
    stopPingTimer();
    if (state.ws) {
      try {
        state.ws.onclose = null;
        state.ws.onerror = null;
        state.ws.close();
      } catch {}
      state.ws = null;
    }
    if (resetNetworkHint) {
      state.publicIpv4 = null;
      teardownAllPeers();
    }

    let savedName = "";
    try { savedName = localStorage.getItem("ot_name") || ""; } catch {}
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    const params = new URLSearchParams({
      deviceId,
      kind: deviceKind,
      os: osLabel,
    });
    if (savedName) params.set("name", savedName);
    if (state.room) params.set("room", state.room);
    if (state.publicIpv4) params.set("ipv4", state.publicIpv4);

    const ws = new WebSocket(`${proto}//${location.host}/ws?${params.toString()}`);
    state.ws = ws;

    ws.onopen = () => {
      state.wsRetry = 0;
      state.lastPongAt = Date.now();
      sigDot.className = "dot online";
      sigStatus.textContent = "Ready · P2P + Auto-Relay";
      detectPublicIpv4(true);
      stopPingTimer();
      state.pingTimer = setInterval(() => {
        if (!state.ws || state.ws.readyState !== WebSocket.OPEN) return;
        if (Date.now() - state.lastPongAt > PONG_TIMEOUT_MS) {
          // Dead half-open socket (e.g. Wi-Fi <-> 4G switch on iOS) -> reset & reconnect now
          connect(true);
          return;
        }
        try {
          state.ws.send(JSON.stringify({ type: "ping" }));
        } catch {
          connect(true);
        }
      }, PING_INTERVAL_MS);
    };

    ws.onmessage = async (ev) => {
      let msg;
      try {
        msg = JSON.parse(ev.data);
      } catch {
        return;
      }
      state.lastPongAt = Date.now();

      if (msg.type === "welcome") {
        state.self = msg.self;
        state.iceServers = msg.iceServers || state.iceServers;
        state.turnConfigured = Boolean(msg.turnConfigured);
        state.room = msg.room || state.room;
        selfNameLabel.textContent = state.self.name;
        selfNameChip.textContent = state.self.name;
        updateRoomUI();
      } else if (msg.type === "peers" || (msg.type === "pong" && Array.isArray(msg.peers))) {
        applyPeers(msg.peers);
      } else if (msg.type === "room-joined") {
        state.room = msg.room;
        updateRoomUI();
        renderRoomModal();
        if (state.pendingJoinClose) {
          state.pendingJoinClose = false;
          state.autoCloseOnRoomPeer = false;
          joinCodeInput.value = "";
          roomModal.classList.add("hidden");
          toast(`Joined Room ${msg.room}!`, "ok");
        }
      } else if (msg.type === "room-left") {
        state.room = null;
        state.pendingJoinClose = false;
        state.autoCloseOnRoomPeer = false;
        updateRoomUI();
        renderRoomModal();
      } else if (msg.type === "signal") {
        await handleSignal(msg.from, msg.signal);
      } else if (msg.type === "relay") {
        handleIncomingRelay(msg.from, msg.fromPeer, msg.payload);
      }
    };

    ws.onclose = (ev) => {
      stopPingTimer();
      if (ev && ev.code === 4001) {
        return; // Replaced by a newer socket from this same deviceId
      }
      sigDot.className = "dot offline";
      sigStatus.textContent = navigator.onLine ? "Reconnecting…" : "Offline — waiting for network…";
      const delay = Math.min(3500, 500 * Math.pow(1.4, state.wsRetry++));
      state.reconnectTimer = setTimeout(() => connect(false), delay);
    };
  }

  function handleNetworkSwitch() {
    if (!navigator.onLine) {
      stopPingTimer();
      teardownAllPeers();
      state.publicIpv4 = null;
      state.peers = [];
      renderRadar();
      sendPanel.classList.add("hidden");
      state.selectedPeerId = null;
      sigDot.className = "dot offline";
      sigStatus.textContent = "Offline — waiting for network…";
      return;
    }
    connect(true);
  }

  function ensureFreshConnection() {
    if (!navigator.onLine) {
      handleNetworkSwitch();
      return;
    }
    if (!state.ws || state.ws.readyState === WebSocket.CLOSED || state.ws.readyState === WebSocket.CLOSING) {
      connect(true);
    } else if (state.ws.readyState === WebSocket.OPEN) {
      state.ws.send(JSON.stringify({ type: "refresh" }));
      detectPublicIpv4(true);
    }
  }

  function sendSig(to, signal) {
    if (state.ws && state.ws.readyState === WebSocket.OPEN) {
      state.ws.send(JSON.stringify({ type: "signal", to, signal }));
    }
  }

  function sendRelayRaw(to, payload) {
    if (!state.ws || state.ws.readyState !== WebSocket.OPEN) {
      throw new Error("Connection lost — wait a second and try again");
    }
    state.ws.send(JSON.stringify({ type: "relay", to, payload }));
  }

  async function sendRelayPub(peerId, reply = true) {
    const me = await getMyEcdh();
    if (!me) return;
    state.relayPubSent.add(peerId);
    try {
      sendRelayRaw(peerId, { type: "e2e-pub", pub: me.pubJwk, kid: me.kid, reply });
    } catch {}
  }

  async function handleE2ePub(peerId, payload) {
    if (!HAS_E2E || !payload || !payload.pub) return;
    const pub = payload.pub;
    if (pub.kty !== "EC" || pub.crv !== "P-256" || typeof pub.x !== "string" || typeof pub.y !== "string") {
      return;
    }
    const me = await getMyEcdh();
    const peerPub = await crypto.subtle.importKey(
      "jwk",
      { kty: "EC", crv: "P-256", x: pub.x, y: pub.y, ext: true },
      { name: "ECDH", namedCurve: "P-256" },
      false,
      []
    );
    const key = await crypto.subtle.deriveKey(
      { name: "ECDH", public: peerPub },
      me.keyPair.privateKey,
      { name: "AES-GCM", length: 256 },
      false,
      ["encrypt", "decrypt"]
    );
    const entry = { key, peerKid: typeof payload.kid === "string" ? payload.kid : "" };
    state.relayKeys.set(peerId, entry);

    const waiters = state.relayKeyWaiters.get(peerId);
    if (waiters) {
      state.relayKeyWaiters.delete(peerId);
      for (const resolve of waiters) resolve(entry);
    }

    if (payload.reply !== false || !state.relayPubSent.has(peerId)) {
      await sendRelayPub(peerId, false);
    }
  }

  async function ensureRelayKey(peerId, timeoutMs = 4500) {
    if (!HAS_E2E) return null;
    const existing = state.relayKeys.get(peerId);
    if (existing) return existing;

    await sendRelayPub(peerId, true);
    const again = state.relayKeys.get(peerId);
    if (again) return again;

    return await new Promise((resolve, reject) => {
      const list = state.relayKeyWaiters.get(peerId) || [];
      const timer = setTimeout(() => {
        const cur = state.relayKeyWaiters.get(peerId);
        if (cur) {
          const idx = cur.indexOf(onReady);
          if (idx >= 0) cur.splice(idx, 1);
          if (!cur.length) state.relayKeyWaiters.delete(peerId);
        }
        reject(new Error("Could not establish encrypted relay — please try again"));
      }, timeoutMs);
      function onReady(entry) {
        clearTimeout(timer);
        if (entry) resolve(entry);
        else reject(new Error("Connection closed before encrypted relay was ready"));
      }
      list.push(onReady);
      state.relayKeyWaiters.set(peerId, list);
    });
  }

  async function sendRelay(to, payload) {
    if (!HAS_E2E) {
      sendRelayRaw(to, payload);
      return;
    }
    const entry = await ensureRelayKey(to);
    const me = await getMyEcdh();
    const iv = crypto.getRandomValues(new Uint8Array(12));
    const plain = new TextEncoder().encode(JSON.stringify(payload));
    const ct = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, entry.key, plain);
    sendRelayRaw(to, {
      type: "e2e-enc",
      kid: me.kid,
      iv: arrayBufferToBase64(iv.buffer),
      ct: arrayBufferToBase64(ct),
    });
  }

  async function sendRelayChunk(to, transferId, sliceBuf) {
    if (!HAS_E2E) {
      sendRelayRaw(to, { type: "file-chunk", id: transferId, data: arrayBufferToBase64(sliceBuf) });
      return;
    }
    const entry = await ensureRelayKey(to);
    const me = await getMyEcdh();
    const iv = crypto.getRandomValues(new Uint8Array(12));
    const ct = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, entry.key, sliceBuf);
    sendRelayRaw(to, {
      type: "e2e-chunk",
      id: transferId,
      kid: me.kid,
      iv: arrayBufferToBase64(iv.buffer),
      ct: arrayBufferToBase64(ct),
    });
  }

  // ---------- Perfect Negotiation WebRTC (Zero Glare!) ----------
  function getOrCreatePeer(peerId) {
    let pc = state.pcs.get(peerId);
    if (pc && pc.connectionState !== "closed" && pc.connectionState !== "failed") {
      return pc;
    }

    pc = new RTCPeerConnection({
      iceServers: state.iceServers,
      bundlePolicy: "max-bundle",
      iceCandidatePoolSize: 2,
    });
    state.pcs.set(peerId, pc);
    if (state.connTypes.get(peerId) !== "relay") {
      state.connTypes.set(peerId, "connecting");
    }
    renderRadar();
    updateSelectedConnBadge();

    pc.onicecandidate = (e) => {
      if (e.candidate) sendSig(peerId, { candidate: e.candidate });
    };

    pc.onnegotiationneeded = async () => {
      try {
        state.makingOffer.set(peerId, true);
        await pc.setLocalDescription();
        sendSig(peerId, { sdp: pc.localDescription });
      } catch {
        // Ignore transient negotiation race
      } finally {
        state.makingOffer.set(peerId, false);
      }
    };

    pc.ondatachannel = (e) => setupDataChannel(peerId, e.channel);

    pc.onconnectionstatechange = async () => {
      if (pc.connectionState === "connected") {
        clearConnectTimer(peerId);
        const mode = await detectRouteType(pc, peerId);
        state.connTypes.set(peerId, mode);
        renderRadar();
        updateSelectedConnBadge();
      } else if (pc.connectionState === "failed" || pc.connectionState === "closed") {
        settlePeerOnRelay(peerId, true);
      }
    };

    // Bound initial WebRTC negotiation so strict NAT settles calmly on RELAYED (never loops!)
    clearConnectTimer(peerId);
    const peer = state.peers.find((x) => x.id === peerId);
    const timeoutMs = (peer && peer.sameLan) ? 5500 : (state.turnConfigured ? 7000 : 3500);
    state.connectTimers.set(peerId, setTimeout(() => {
      const dc = state.dcs.get(peerId);
      if (!dc || dc.readyState !== "open") {
        settlePeerOnRelay(peerId, true);
      }
    }, timeoutMs));

    return pc;
  }

  function initiateDirectConnection(peerId) {
    const existingDc = state.dcs.get(peerId);
    if (existingDc && existingDc.readyState === "open") return;
    const pc = getOrCreatePeer(peerId);
    if (!state.dcs.get(peerId) && !state.makingOffer.get(peerId)) {
      const dc = pc.createDataChannel("opentransfer", { ordered: true });
      setupDataChannel(peerId, dc);
    }
  }

  function isPrivateIp(addr) {
    if (!addr || typeof addr !== "string") return false;
    const ip = addr.replace(/^\[|\]$/g, "");
    if (ip.endsWith(".local")) return true; // mDNS obfuscated local Wi-Fi candidate
    if (/^(10\.|192\.168\.|169\.254\.)/.test(ip)) return true;
    const m172 = ip.match(/^172\.(\d+)\./);
    if (m172 && Number(m172[1]) >= 16 && Number(m172[1]) <= 31) return true;
    if (/^(fe80|fc|fd)/i.test(ip)) return true;
    return false;
  }

  async function detectRouteType(pc, peerId) {
    const peer = state.peers.find((x) => x.id === peerId);
    const sameLan = Boolean(peer && peer.sameLan);
    try {
      const stats = await pc.getStats();
      // 1. Prefer spec-standard transport.selectedCandidatePairId
      let selectedPair = null;
      for (const report of stats.values()) {
        if (report.type === "transport" && report.selectedCandidatePairId) {
          selectedPair = stats.get(report.selectedCandidatePairId) || null;
          break;
        }
      }
      // 2. Fallback to nominated/succeeded pair
      if (!selectedPair) {
        for (const report of stats.values()) {
          if (report.type === "candidate-pair" && (report.nominated || report.state === "succeeded")) {
            selectedPair = report;
            break;
          }
        }
      }
      if (selectedPair) {
        const local = stats.get(selectedPair.localCandidateId);
        const remote = stats.get(selectedPair.remoteCandidateId);
        if (local && remote) {
          if (local.candidateType === "relay" || remote.candidateType === "relay") return "relay";
          if (
            (local.candidateType === "host" && remote.candidateType === "host") ||
            (isPrivateIp(local.address) && isPrivateIp(remote.address)) ||
            sameLan
          ) {
            return "lan";
          }
          return "p2p";
        }
      }
    } catch {}
    return sameLan ? "lan" : "p2p";
  }

  function setupDataChannel(peerId, dc) {
    dc.binaryType = "arraybuffer";
    state.dcs.set(peerId, dc);

    dc.onopen = async () => {
      clearConnectTimer(peerId);
      const pc = state.pcs.get(peerId);
      const mode = pc ? await detectRouteType(pc, peerId) : "p2p";
      state.connTypes.set(peerId, mode);
      renderRadar();
      updateSelectedConnBadge();
    };

    dc.onclose = () => {
      if (state.dcs.get(peerId) === dc) {
        state.dcs.delete(peerId);
        if (state.connTypes.get(peerId) !== "relay") {
          state.connTypes.delete(peerId);
        }
        renderRadar();
        updateSelectedConnBadge();
      }
    };

    dc.onmessage = (ev) => {
      if (typeof ev.data === "string") {
        handleIncomingMeta(peerId, null, JSON.parse(ev.data), state.connTypes.get(peerId) || "p2p");
      } else {
        for (const item of state.incomingFiles.values()) {
          if (item.fromId === peerId) {
            appendIncomingChunk(item, ev.data);
            break;
          }
        }
      }
    };
  }

  function appendIncomingChunk(item, arrayBuf) {
    const byteLen = arrayBuf.byteLength;
    if (item.useOpfs) {
      // Zero-copy transfer to OPFS Web Worker (near-zero RAM usage!)
      opfsStore.write(item.meta.id, arrayBuf);
    } else {
      item.chunks.push(arrayBuf);
    }
    item.received += byteLen;
    item.lastChunkAt = performance.now();
    updateIncomingProgress(item, false);
  }

  // ---------- Receiver Live Progress (Pinned Top Banner + Card) ----------
  function sendControlToPeer(peerId, transport, payload) {
    try {
      if (transport && transport.kind === "webrtc" && transport.dc && transport.dc.readyState === "open") {
        transport.dc.send(JSON.stringify(payload));
        return;
      }
    } catch {}
    const dc = state.dcs.get(peerId);
    if (dc && dc.readyState === "open") {
      try {
        dc.send(JSON.stringify(payload));
        return;
      } catch {}
    }
    sendRelay(peerId, payload).catch(() => {});
  }

  function cancelActiveOutgoing() {
    const out = state.activeOutgoing;
    if (!out) return;
    state.cancelBatch = true;
    state.cancelledOutgoing.add(out.id);
    cancelSendBtn.disabled = true;
    cancelSendBtn.textContent = "Cancelling…";
    sendControlToPeer(out.peerId, out.transport, {
      type: "file-cancel",
      id: out.id,
      name: out.name,
      by: "sender",
    });
  }

  function buildIncomingItemEl(item, onDismiss, onCancel) {
    const r = routeDisplay(item.route);
    const root = document.createElement("div");
    root.className = `incoming-item ${r.cls}`;

    const head = document.createElement("div");
    head.className = "incoming-head";

    const from = document.createElement("div");
    from.className = "incoming-from";
    const fromTxt = document.createElement("span");
    fromTxt.textContent = `Receiving from ${item.fromName}`;
    const routePill = document.createElement("span");
    routePill.className = `route-pill ${r.cls}`;
    routePill.textContent = r.label;
    from.appendChild(fromTxt);
    from.appendChild(routePill);

    const right = document.createElement("div");
    right.style.display = "flex";
    right.style.alignItems = "center";
    right.style.gap = "8px";
    const pct = document.createElement("span");
    pct.className = "incoming-pct";
    pct.textContent = "0%";
    const cancelBtn = document.createElement("button");
    cancelBtn.type = "button";
    cancelBtn.className = "btn btn-xs btn-danger";
    cancelBtn.textContent = "Cancel";
    cancelBtn.addEventListener("click", onCancel);
    const dismiss = document.createElement("button");
    dismiss.type = "button";
    dismiss.className = "icon-x hidden";
    dismiss.style.width = "24px";
    dismiss.style.height = "24px";
    dismiss.style.fontSize = "15px";
    dismiss.setAttribute("aria-label", "Dismiss");
    dismiss.textContent = "×";
    dismiss.addEventListener("click", onDismiss);
    right.appendChild(pct);
    right.appendChild(cancelBtn);
    right.appendChild(dismiss);

    head.appendChild(from);
    head.appendChild(right);

    const fileEl = document.createElement("div");
    fileEl.className = "incoming-file";
    fileEl.textContent = item.meta.name;

    const track = document.createElement("div");
    track.className = "track";
    const fill = document.createElement("div");
    fill.className = `fill ${r.cls}`;
    track.appendChild(fill);

    const meta = document.createElement("div");
    meta.className = "transfer-meta";
    meta.textContent = `0 B / ${formatBytes(item.meta.size)} · Starting…`;

    const actions = document.createElement("div");
    actions.className = "incoming-actions hidden";

    root.appendChild(head);
    root.appendChild(fileEl);
    root.appendChild(track);
    root.appendChild(meta);
    root.appendChild(actions);

    return { root, fromTxt, fill, pct, meta, routePill, actions, cancelBtn, dismiss };
  }

  function syncIncomingVisibility() {
    const overlayCount = incomingOverlayList.children.length;
    incomingOverlay.classList.toggle("hidden", overlayCount === 0);
    const activeCount = state.incomingFiles.size;
    incomingCount.textContent = String(activeCount);
    incomingCard.classList.toggle("hidden", incomingList.children.length === 0);
  }

  function ensureIncomingRow(item) {
    let pair = state.incomingEls.get(item.meta.id);
    if (pair) return pair;

    const dismissFn = () => removeIncomingItem(item.meta.id);
    const cancelFn = () => {
      const active = state.incomingFiles.get(item.meta.id);
      if (active) {
        sendControlToPeer(active.fromId, null, {
          type: "file-cancel",
          id: active.meta.id,
          name: active.meta.name,
          by: "receiver",
        });
        showIncomingCancelled(active, "You cancelled this transfer");
        toast(`Cancelled ${active.meta.name}`, "info");
      } else {
        removeIncomingItem(item.meta.id);
      }
    };
    const overlay = buildIncomingItemEl(item, dismissFn, cancelFn);
    const card = buildIncomingItemEl(item, dismissFn, cancelFn);

    incomingOverlayList.prepend(overlay.root);
    incomingList.prepend(card.root);
    pair = { overlay, card, holdTimer: null };
    state.incomingEls.set(item.meta.id, pair);
    syncIncomingVisibility();
    return pair;
  }

  function updateIncomingProgress(item, force = false) {
    const now = performance.now();
    const total = Math.max(0, Number(item.meta.size) || 0);
    const pctNum = total > 0 ? Math.min(100, Math.round((item.received / total) * 100)) : 0;
    if (!force && now - item.lastRenderAt < 75 && pctNum === item.lastPct) {
      return;
    }
    item.lastRenderAt = now;
    item.lastPct = pctNum;

    const pair = ensureIncomingRow(item);
    const elapsed = Math.max(0.05, (now - item.startedAt) / 1000);
    const speed = item.received / elapsed;
    const remain = total > item.received && speed > 0 ? (total - item.received) / speed : 0;
    const r = routeDisplay(item.route);

    const pctTxt = total > 0 ? `${pctNum}%` : formatBytes(item.received);
    const widthTxt = total > 0 ? `${pctNum}%` : "100%";
    const etaPart = total > item.received ? ` · ${formatEta(remain)}` : "";
    const metaTxt = `${formatBytes(item.received)} / ${formatBytes(total)} · ${formatBytes(speed)}/s${etaPart} (${r.label}${item.useOpfs ? " · Disk" : ""})`;

    for (const ref of [pair.overlay, pair.card]) {
      ref.pct.textContent = pctTxt;
      ref.fill.style.width = widthTxt;
      ref.meta.textContent = metaTxt;
    }
  }

  function sanitizeFileName(name) {
    const raw = String(name || "download").replace(/[\\/:*?"<>|\u0000-\u001f]+/g, "_").trim();
    return raw || "download";
  }

  async function resolveOpenTransferDir(rootHandle) {
    if (!rootHandle) return null;
    if (String(rootHandle.name || "").toLowerCase() === "opentransfer") {
      return rootHandle;
    }
    return await rootHandle.getDirectoryHandle("OpenTransfer", { create: true });
  }

  async function getUniqueFileName(dirHandle, desiredName) {
    const clean = sanitizeFileName(desiredName);
    const dot = clean.lastIndexOf(".");
    const base = dot > 0 ? clean.slice(0, dot) : clean;
    const ext = dot > 0 ? clean.slice(dot) : "";
    let candidate = clean;
    for (let i = 1; i <= 999; i++) {
      try {
        await dirHandle.getFileHandle(candidate, { create: false });
        candidate = `${base} (${i})${ext}`;
      } catch (err) {
        if (err && err.name === "NotFoundError") return candidate;
        return candidate;
      }
    }
    return `${base}_${Date.now()}${ext}`;
  }

  async function saveBlobToOpenTransferFolder(blob, fileName) {
    const handle = state.saveDirHandle;
    if (!HAS_DIR_PICKER || !handle) return { saved: false };
    try {
      const perm = await handle.queryPermission({ mode: "readwrite" });
      state.saveDirPerm = perm === "granted" ? "granted" : "prompt";
      updateFolderUI();
      if (perm !== "granted") return { saved: false, reason: "permission" };

      const targetDir = await resolveOpenTransferDir(handle);
      const savedName = await getUniqueFileName(targetDir, fileName);
      const fileHandle = await targetDir.getFileHandle(savedName, { create: true });
      const writable = await fileHandle.createWritable();
      if (typeof blob.stream === "function") {
        await blob.stream().pipeTo(writable);
      } else {
        await writable.write(blob);
        await writable.close();
      }
      return { saved: true, savedName, folderLabel: targetDir.name || "OpenTransfer" };
    } catch {
      return { saved: false, reason: "error" };
    }
  }

  function updateFolderUI() {
    if (!HAS_DIR_PICKER) {
      saveFolderBtn.className = "btn btn-xs btn-folder";
      saveFolderBtn.textContent = "Folder: Guide";
      chooseFolderModalBtn.classList.add("hidden");
      forgetFolderBtn.classList.add("hidden");
      return;
    }
    chooseFolderModalBtn.classList.remove("hidden");
    if (state.saveDirHandle && state.saveDirPerm === "granted") {
      saveFolderBtn.className = "btn btn-xs btn-folder linked";
      saveFolderBtn.textContent = "Folder: OpenTransfer ✓";
      forgetFolderBtn.classList.remove("hidden");
    } else if (state.saveDirHandle && state.saveDirPerm === "prompt") {
      saveFolderBtn.className = "btn btn-xs btn-folder prompt";
      saveFolderBtn.textContent = "Enable OpenTransfer Folder";
      forgetFolderBtn.classList.remove("hidden");
    } else {
      saveFolderBtn.className = "btn btn-xs btn-folder";
      saveFolderBtn.textContent = "Set OpenTransfer Folder";
      forgetFolderBtn.classList.add("hidden");
    }
  }

  async function restoreSavedFolderHandle() {
    if (!HAS_DIR_PICKER) {
      updateFolderUI();
      return;
    }
    const handle = await idbGetDirHandle();
    if (handle) {
      state.saveDirHandle = handle;
      try {
        const perm = await handle.queryPermission({ mode: "readwrite" });
        state.saveDirPerm = perm === "granted" ? "granted" : "prompt";
      } catch {
        state.saveDirPerm = "prompt";
      }
    }
    updateFolderUI();
  }

  async function pickOrEnableOpenTransferFolder() {
    if (!HAS_DIR_PICKER) {
      folderModal.classList.remove("hidden");
      return;
    }
    // If we already have a stored handle needing re-permission, 1-click re-enable!
    if (state.saveDirHandle && state.saveDirPerm === "prompt") {
      try {
        const perm = await state.saveDirHandle.requestPermission({ mode: "readwrite" });
        if (perm === "granted") {
          await resolveOpenTransferDir(state.saveDirHandle);
          state.saveDirPerm = "granted";
          updateFolderUI();
          folderModal.classList.add("hidden");
          toast("Files will save directly into OpenTransfer folder!", "ok");
          return;
        }
      } catch {}
    }
    try {
      const handle = await window.showDirectoryPicker({
        id: "opentransfer-downloads",
        mode: "readwrite",
        startIn: "downloads",
      });
      await resolveOpenTransferDir(handle);
      state.saveDirHandle = handle;
      state.saveDirPerm = "granted";
      await idbSetDirHandle(handle);
      updateFolderUI();
      folderModal.classList.add("hidden");
      const label = String(handle.name || "").toLowerCase() === "opentransfer"
        ? handle.name
        : `${handle.name}/OpenTransfer`;
      toast(`Saving files directly to ${label}!`, "ok");
    } catch (err) {
      if (err && err.name === "AbortError") return;
      folderModal.classList.remove("hidden");
    }
  }

  function completeIncomingBanner(item, url, saveInfo = {}) {
    const pair = ensureIncomingRow(item);
    const total = formatBytes(item.meta.size);
    const r = routeDisplay(item.route);
    const folderSaved = Boolean(saveInfo.folderSaved);
    const autoDownloaded = Boolean(saveInfo.autoDownloaded);
    for (const ref of [pair.overlay, pair.card]) {
      ref.root.classList.add("done");
      ref.fromTxt.textContent = folderSaved
        ? `Saved to OpenTransfer\\`
        : autoDownloaded
          ? `Saved from ${item.fromName}`
          : `Received from ${item.fromName}`;
      ref.pct.textContent = "100%";
      ref.fill.className = "fill done";
      ref.fill.style.width = "100%";
      ref.cancelBtn.classList.add("hidden");
      ref.dismiss.classList.remove("hidden");
      const statusSuffix = folderSaved
        ? ` · Saved to ${saveInfo.folderLabel || "OpenTransfer"}`
        : autoDownloaded
          ? " · Auto-downloaded"
          : "";
      const diskSuffix = item.useOpfs ? " · Disk" : "";
      ref.meta.textContent = `${total} · Complete (${r.label}${diskSuffix}${statusSuffix})`;
      ref.actions.textContent = "";
      const dl = document.createElement("a");
      dl.className = "btn btn-xs btn-primary";
      dl.href = url;
      dl.download = item.meta.name;
      dl.textContent = (folderSaved || autoDownloaded) ? "Save Again" : "Download File";
      ref.actions.appendChild(dl);
      ref.actions.classList.remove("hidden");
    }
    if (pair.holdTimer) clearTimeout(pair.holdTimer);
    pair.holdTimer = setTimeout(() => removeIncomingItem(item.meta.id), DONE_BANNER_HOLD_MS);
    syncIncomingVisibility();
  }

  function showIncomingCancelled(item, reasonText) {
    if (item && item.useOpfs) {
      opfsStore.abort(item.meta.id, item.opfsName);
      item.useOpfs = false;
    }
    state.incomingFiles.delete(item.meta.id);
    const pair = ensureIncomingRow(item);
    for (const ref of [pair.overlay, pair.card]) {
      ref.root.classList.remove("done", "lan", "relay");
      ref.root.classList.add("cancelled");
      ref.fromTxt.textContent = `Transfer cancelled`;
      ref.pct.textContent = "CANCELLED";
      ref.fill.className = "fill cancelled";
      ref.cancelBtn.classList.add("hidden");
      ref.dismiss.classList.remove("hidden");
      ref.actions.classList.add("hidden");
      ref.meta.textContent = `${item.meta.name} · ${reasonText}`;
    }
    if (pair.holdTimer) clearTimeout(pair.holdTimer);
    pair.holdTimer = setTimeout(() => removeIncomingItem(item.meta.id), 3200);
    syncIncomingVisibility();
  }

  function removeIncomingItem(id) {
    const active = state.incomingFiles.get(id);
    if (active && active.useOpfs) {
      opfsStore.abort(id, active.opfsName);
    }
    state.incomingFiles.delete(id);
    const pair = state.incomingEls.get(id);
    if (pair) {
      if (pair.holdTimer) clearTimeout(pair.holdTimer);
      pair.overlay.root.remove();
      pair.card.root.remove();
      state.incomingEls.delete(id);
    }
    syncIncomingVisibility();
  }

  setInterval(() => {
    const now = performance.now();
    for (const [id, item] of Array.from(state.incomingFiles.entries())) {
      if (now - item.lastChunkAt > INCOMING_STALE_MS) {
        removeIncomingItem(id);
        toast(`Transfer of ${item.meta.name} from ${item.fromName} stopped`, "err");
      }
    }
  }, 2000);

  function handleIncomingMeta(peerId, fromPeer, meta, route) {
    if (!meta || !meta.type) return;
    const senderName = (fromPeer && fromPeer.name) || peerName(peerId);
    if (meta.type === "route-hint") {
      if (meta.mode === "relay") {
        const dc = state.dcs.get(peerId);
        if (!dc || dc.readyState !== "open") {
          settlePeerOnRelay(peerId, false);
        }
      }
      return;
    }
    if (meta.type === "file-cancel") {
      // Case 1: Receiver cancelled our outgoing upload
      if (state.activeOutgoing && state.activeOutgoing.id === meta.id) {
        state.cancelledOutgoing.add(meta.id);
        state.cancelBatch = true;
        toast(`${senderName} cancelled the transfer`, "err");
      }
      // Case 2: Sender cancelled an incoming file we are receiving
      const item = state.incomingFiles.get(meta.id);
      if (item) {
        const who = meta.by === "receiver" ? "Cancelled" : `Cancelled by ${senderName}`;
        showIncomingCancelled(item, who);
        if (meta.by !== "receiver") {
          toast(`Transfer cancelled by ${senderName}`, "err");
        }
      }
      return;
    }
    if (meta.type === "text") {
      addReceived({ kind: "text", fromName: senderName, route, text: meta.text });
      toast(`Text received from ${senderName}!`, "ok");
    } else if (meta.type === "file-start") {
      const now = performance.now();
      const item = {
        meta,
        chunks: [],
        received: 0,
        fromId: peerId,
        fromName: senderName,
        route,
        useOpfs: false,
        opfsName: null,
        startedAt: now,
        lastChunkAt: now,
        lastRenderAt: 0,
        lastPct: -1,
      };
      if (opfsStore.isAvailable()) {
        const opfsName = opfsStore.open(meta.id, (errMsg) => {
          const cur = state.incomingFiles.get(meta.id);
          if (cur) {
            cur.useOpfs = false;
            showIncomingCancelled(cur, "Device storage full or unavailable");
            toast(`Storage error: ${errMsg}`, "err");
          }
        });
        if (opfsName) {
          item.useOpfs = true;
          item.opfsName = opfsName;
        }
      }
      state.incomingFiles.set(meta.id, item);
      ensureIncomingRow(item);
      updateIncomingProgress(item, true);
    } else if (meta.type === "file-chunk") {
      const item = state.incomingFiles.get(meta.id);
      if (item && meta.data) {
        const arr = base64ToUint8Array(meta.data);
        appendIncomingChunk(item, arr.buffer);
      }
    } else if (meta.type === "file-end") {
      const item = state.incomingFiles.get(meta.id);
      if (item) {
        state.incomingFiles.delete(meta.id);
        finalizeIncomingFile(item, senderName, route).catch((e) => {
          toast(`Failed to save ${item.meta.name}: ${e.message || e}`, "err");
          removeIncomingItem(item.meta.id);
        });
      }
    }
  }

  function triggerAutoDownload(url, fileName) {
    try {
      const a = document.createElement("a");
      a.href = url;
      a.download = fileName || "download";
      a.rel = "noopener";
      a.style.display = "none";
      document.body.appendChild(a);
      a.click();
      setTimeout(() => a.remove(), 100);
      return true;
    } catch {
      return false;
    }
  }

  async function finalizeIncomingFile(item, senderName, route) {
    let blob;
    let opfsName = null;
    if (item.useOpfs && item.opfsName) {
      const closed = await opfsStore.close(item.meta.id);
      if (!closed || !closed.ok) {
        throw new Error("Could not finalize file on disk");
      }
      blob = await opfsStore.getFileBlob(item.opfsName, item.meta.name, item.meta.mime);
      opfsName = item.opfsName;
    } else {
      blob = new Blob(item.chunks, { type: item.meta.mime || "application/octet-stream" });
      item.chunks = [];
    }
    const url = URL.createObjectURL(blob);
    let folderSaved = false;
    let savedName = item.meta.name;
    let folderLabel = "";
    let autoDownloaded = false;
    if (state.autoDownload) {
      const fRes = await saveBlobToOpenTransferFolder(blob, item.meta.name);
      if (fRes.saved) {
        folderSaved = true;
        savedName = fRes.savedName || item.meta.name;
        folderLabel = fRes.folderLabel || "OpenTransfer";
      } else {
        autoDownloaded = triggerAutoDownload(url, item.meta.name);
      }
    }
    completeIncomingBanner(item, url, { folderSaved, autoDownloaded, folderLabel });
    addReceived({
      kind: "file",
      fromName: item.fromName || senderName,
      route: item.route || route,
      fileName: savedName,
      fileSize: item.meta.size,
      mime: item.meta.mime || "",
      storage: opfsName ? "disk" : "ram",
      opfsName,
      folderSaved,
      folderLabel,
      autoDownloaded,
      url,
    });
    if (folderSaved) {
      toast(`Saved ${savedName} to ${folderLabel}/!`, "ok");
    } else if (autoDownloaded) {
      toast(`Downloaded ${item.meta.name}!`, "ok");
    } else {
      toast(`Received ${item.meta.name}!`, "ok");
    }
  }

  function handleIncomingRelay(fromId, fromPeer, payload) {
    if (!payload) return;
    // Always handle ECDH key exchange immediately so senders never deadlock
    if (payload.type === "e2e-pub") {
      handleE2ePub(fromId, payload).catch(() => {});
      return;
    }
    const prev = state.relayRecvQueue.get(fromId) || Promise.resolve();
    const next = prev
      .then(() => processIncomingRelay(fromId, fromPeer, payload))
      .catch(() => {});
    state.relayRecvQueue.set(fromId, next);
  }

  async function processIncomingRelay(fromId, fromPeer, payload) {
    const dc = state.dcs.get(fromId);
    if (!dc || dc.readyState !== "open") {
      state.connTypes.set(fromId, "relay");
      renderRadar();
      updateSelectedConnBadge();
    }
    if (payload.type === "e2e-enc" || payload.type === "e2e-chunk") {
      if (!HAS_E2E) return;
      let entry = state.relayKeys.get(fromId);
      if (!entry || (payload.kid && entry.peerKid && payload.kid !== entry.peerKid)) {
        // Key missing or peer rotated keys -> request fresh key exchange
        await sendRelayPub(fromId, true);
        return;
      }
      try {
        const iv = base64ToUint8Array(payload.iv);
        const ct = base64ToUint8Array(payload.ct);
        const plainBuf = await crypto.subtle.decrypt({ name: "AES-GCM", iv }, entry.key, ct);
        if (payload.type === "e2e-enc") {
          const inner = JSON.parse(new TextDecoder().decode(plainBuf));
          handleIncomingMeta(fromId, fromPeer, inner, "relay");
        } else {
          const item = state.incomingFiles.get(payload.id);
          if (item) {
            appendIncomingChunk(item, plainBuf);
          }
        }
      } catch {
        // Resync keys on decrypt failure (e.g. peer restarted tab)
        clearRelayCrypto(fromId);
        await sendRelayPub(fromId, true);
      }
      return;
    }
    handleIncomingMeta(fromId, fromPeer, payload, "relay");
  }

  async function flushPendingIce(peerId, pc) {
    const q = state.pendingIce.get(peerId) || [];
    state.pendingIce.delete(peerId);
    for (const cand of q) {
      try { await pc.addIceCandidate(new RTCIceCandidate(cand)); } catch {}
    }
  }

  async function handleSignal(fromId, signal) {
    if (!signal) return;
    // Don't reopen a failed direct WebRTC loop once settled on relay
    if (state.connTypes.get(fromId) === "relay" && !state.pcs.has(fromId)) {
      return;
    }
    state.autoTried.add(fromId);
    const pc = getOrCreatePeer(fromId);
    try {
      if (signal.sdp) {
        const desc = new RTCSessionDescription(signal.sdp);
        const offerCollision =
          desc.type === "offer" &&
          (state.makingOffer.get(fromId) || pc.signalingState !== "stable");

        const polite = isPolite(fromId);
        if (offerCollision && !polite) {
          return;
        }
        await pc.setRemoteDescription(desc);
        await flushPendingIce(fromId, pc);
        if (desc.type === "offer") {
          await pc.setLocalDescription();
          sendSig(fromId, { sdp: pc.localDescription });
        }
      } else if (signal.candidate) {
        if (pc.remoteDescription && pc.remoteDescription.type) {
          try { await pc.addIceCandidate(new RTCIceCandidate(signal.candidate)); } catch {}
        } else {
          const list = state.pendingIce.get(fromId) || [];
          list.push(signal.candidate);
          state.pendingIce.set(fromId, list);
        }
      }
    } catch {
      // Relay fallback guarantees transfer even if direct signaling fails
    }
  }

  async function getTransport(peerId) {
    const existing = state.dcs.get(peerId);
    if (existing && existing.readyState === "open") {
      const peer = state.peers.find((x) => x.id === peerId);
      const route = getPeerStatus(peer);
      return { kind: "webrtc", dc: existing, route };
    }

    // Already settled on encrypted relay? Send INSTANTLY with zero wait!
    if (state.connTypes.get(peerId) === "relay" && state.ws && state.ws.readyState === WebSocket.OPEN) {
      return { kind: "relay", route: "relay" };
    }

    const peer = state.peers.find((x) => x.id === peerId);
    const sameLan = Boolean(peer && peer.sameLan);
    const waitMs = sameLan ? LAN_CONNECT_TIMEOUT_MS : (state.turnConfigured ? 4000 : REMOTE_CONNECT_TIMEOUT_MS);

    if (!state.pcs.has(peerId)) {
      state.autoTried.add(peerId);
      initiateDirectConnection(peerId);
    }
    const start = Date.now();
    while (Date.now() - start < waitMs) {
      if (state.connTypes.get(peerId) === "relay") break;
      const dc = state.dcs.get(peerId);
      if (dc && dc.readyState === "open") {
        const route = getPeerStatus(peer);
        return { kind: "webrtc", dc, route };
      }
      await new Promise((r) => setTimeout(r, 100));
    }

    if (state.ws && state.ws.readyState === WebSocket.OPEN) {
      settlePeerOnRelay(peerId, true);
      return { kind: "relay", route: "relay" };
    }
    throw new Error("Connection lost — please refresh and try again");
  }

  function peerName(id) {
    const p = state.peers.find((x) => x.id === id);
    return p ? p.name : "Peer";
  }

  async function sendTextToSelected() {
    const peerId = state.selectedPeerId;
    const text = msgInput.value;
    if (!peerId || !text) return;
    sendMsgBtn.disabled = true;
    try {
      const t = await getTransport(peerId);
      if (t.kind === "webrtc") {
        t.dc.send(JSON.stringify({ type: "text", text }));
        toast(`Sent directly to ${peerName(peerId)}!`, "ok");
      } else {
        await sendRelay(peerId, { type: "text", text });
        toast(`Sent to ${peerName(peerId)} (${HAS_E2E ? "E2E encrypted relay" : "relay"})!`, "ok");
      }
      msgInput.value = "";
    } catch (e) {
      toast(e.message, "err");
    } finally {
      sendMsgBtn.disabled = false;
    }
  }

  async function sendFilesToSelected(fileList) {
    const peerId = state.selectedPeerId;
    const files = Array.from(fileList || []);
    if (!peerId || !files.length) return;
    state.cancelBatch = false;
    let wasCancelled = false;
    try {
      const t = await getTransport(peerId);
      if (t.kind === "webrtc") {
        t.dc.bufferedAmountLowThreshold = 256 * 1024;
      }

      for (const file of files) {
        if (state.cancelBatch) {
          wasCancelled = true;
          break;
        }
        const id = Math.random().toString(36).slice(2);
        state.activeOutgoing = { id, peerId, name: file.name, transport: t };
        transferBox.classList.remove("hidden");
        transferFill.classList.remove("cancelled");
        cancelSendBtn.disabled = false;
        cancelSendBtn.textContent = "Cancel";
        cancelSendBtn.classList.remove("hidden");
        const modeTag = t.route === "lan" ? "DIRECT LAN" : t.kind === "webrtc" ? "DIRECT P2P" : (HAS_E2E ? "E2E RELAY" : "RELAY");
        transferLabel.textContent = `${modeTag}: ${file.name}`;

        if (t.kind === "webrtc") {
          t.dc.send(JSON.stringify({ type: "file-start", id, name: file.name, size: file.size, mime: file.type }));
        } else {
          await sendRelay(peerId, { type: "file-start", id, name: file.name, size: file.size, mime: file.type });
        }

        let offset = 0;
        const started = performance.now();
        while (offset < file.size) {
          if (state.cancelledOutgoing.has(id) || state.cancelBatch) {
            wasCancelled = true;
            break;
          }
          const slice = await file.slice(offset, offset + CHUNK_SIZE).arrayBuffer();
          if (state.cancelledOutgoing.has(id) || state.cancelBatch) {
            wasCancelled = true;
            break;
          }
          const byteLen = slice.byteLength;
          if (t.kind === "webrtc") {
            if (t.dc.bufferedAmount > 1024 * 1024) {
              await new Promise((res) => { t.dc.onbufferedamountlow = () => { t.dc.onbufferedamountlow = null; res(); }; });
            }
            if (state.cancelledOutgoing.has(id) || state.cancelBatch) {
              wasCancelled = true;
              break;
            }
            t.dc.send(slice);
          } else {
            await sendRelayChunk(peerId, id, slice);
            if (state.ws && state.ws.bufferedAmount > 512 * 1024) {
              await new Promise((r) => setTimeout(r, 35));
            }
          }
          offset += byteLen;
          const pct = Math.min(100, Math.round((offset / Math.max(1, file.size)) * 100));
          const speed = offset / Math.max(0.1, (performance.now() - started) / 1000);
          transferPct.textContent = `${pct}%`;
          transferFill.style.width = `${pct}%`;
          transferMeta.textContent = `${formatBytes(offset)} / ${formatBytes(file.size)} · ${formatBytes(speed)}/s (${modeTag})`;
        }

        if (wasCancelled || state.cancelledOutgoing.has(id)) {
          transferLabel.textContent = `Cancelled: ${file.name}`;
          transferPct.textContent = "CANCELLED";
          transferFill.classList.add("cancelled");
          transferMeta.textContent = `Stopped at ${formatBytes(offset)} / ${formatBytes(file.size)}`;
          cancelSendBtn.classList.add("hidden");
          toast(`Transfer cancelled`, "info");
          break;
        }

        if (t.kind === "webrtc") {
          t.dc.send(JSON.stringify({ type: "file-end", id }));
        } else {
          await sendRelay(peerId, { type: "file-end", id });
        }
        toast(`Sent ${file.name} (${modeTag})!`, "ok");
      }
    } catch (e) {
      toast(e.message, "err");
    } finally {
      state.activeOutgoing = null;
      state.cancelBatch = false;
      setTimeout(() => {
        if (!state.activeOutgoing) {
          transferBox.classList.add("hidden");
          transferFill.classList.remove("cancelled");
          cancelSendBtn.classList.remove("hidden");
          cancelSendBtn.disabled = false;
          cancelSendBtn.textContent = "Cancel";
        }
      }, wasCancelled ? 1400 : 900);
      filePicker.value = "";
    }
  }

  function renderRadar() {
    const sig = state.peers.map((p) => {
      const d = routeDisplay(getPeerStatus(p));
      const sel = state.selectedPeerId === p.id ? "1" : "0";
      return `${p.id}|${p.name}|${p.deviceKind}|${p.sameLan ? 1 : 0}|${p.viaRoom || ""}|${d.cls}|${sel}`;
    }).join(";");
    if (sig === state.lastRadarSig && peersLayer.children.length === Math.min(8, state.peers.length)) {
      return;
    }
    state.lastRadarSig = sig;
    peersLayer.textContent = "";
    emptyHint.classList.toggle("hidden", state.peers.length > 0);
    const slots = [
      { x: 24, y: 30 }, { x: 76, y: 30 }, { x: 20, y: 72 }, { x: 80, y: 72 },
      { x: 50, y: 16 }, { x: 14, y: 50 }, { x: 86, y: 50 }, { x: 50, y: 84 },
    ];
    state.peers.slice(0, slots.length).forEach((p, idx) => {
      const pos = slots[idx];
      const status = getPeerStatus(p);
      const d = routeDisplay(status);

      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = `peer-node is-${d.cls}${state.selectedPeerId === p.id ? " selected" : ""}`;
      btn.style.left = `${pos.x}%`;
      btn.style.top = `${pos.y}%`;

      const av = document.createElement("div");
      av.className = `avatar ${d.cls}`;
      av.appendChild(deviceSvg(p.deviceKind));

      const lbl = document.createElement("div");
      lbl.className = "node-label";
      lbl.textContent = p.name;

      const sub = document.createElement("div");
      sub.className = "node-sub";
      sub.textContent = d.label;

      btn.appendChild(av);
      btn.appendChild(lbl);
      btn.appendChild(sub);

      if (!p.sameLan && p.viaRoom) {
        const reason = document.createElement("div");
        reason.className = "node-reason";
        reason.textContent = `Room ${p.viaRoom}`;
        btn.appendChild(reason);
      }

      btn.addEventListener("click", () => {
        state.selectedPeerId = p.id;
        targetName.textContent = p.name;
        sendPanel.classList.remove("hidden");
        if (state.connTypes.get(p.id) !== "relay" && !state.autoTried.has(p.id) && !state.pcs.has(p.id)) {
          state.autoTried.add(p.id);
          initiateDirectConnection(p.id);
        }
        updateSelectedConnBadge();
        renderRadar();
      });
      peersLayer.appendChild(btn);
    });
  }

  function updateSelectedConnBadge() {
    if (!state.selectedPeerId) return;
    const peer = state.peers.find((p) => p.id === state.selectedPeerId);
    if (!peer) return;
    const d = routeDisplay(getPeerStatus(peer));
    targetConnBadge.className = `conn-badge ${d.cls}`;
    targetConnBadge.textContent = !peer.sameLan && peer.viaRoom
      ? `${d.label} · Room ${peer.viaRoom}`
      : d.label;
  }

  function addReceived(item) {
    state.received.unshift(item);
    recvCount.textContent = String(state.received.length);
    recvList.textContent = "";
    state.received.forEach((it) => {
      const box = document.createElement("div");
      box.className = "recv-item";
      const h = document.createElement("div");
      h.className = "recv-head";
      const fromSpan = document.createElement("span");
      fromSpan.textContent = `From ${it.fromName}`;
      const r = routeDisplay(it.route);
      const pill = document.createElement("span");
      pill.className = `route-pill ${r.cls}`;
      pill.textContent = r.label;
      h.appendChild(fromSpan);
      h.appendChild(pill);
      box.appendChild(h);

      if (it.kind === "text") {
        const pre = document.createElement("pre");
        pre.className = "recv-text";
        pre.textContent = it.text;
        box.appendChild(pre);
        const acts = document.createElement("div");
        acts.className = "recv-actions";
        const copyBtn = document.createElement("button");
        copyBtn.type = "button";
        copyBtn.className = "btn btn-xs btn-primary";
        copyBtn.textContent = "Copy Text";
        copyBtn.addEventListener("click", async () => {
          try { await navigator.clipboard.writeText(it.text); toast("Copied!", "ok"); }
          catch { toast("Select text to copy", "info"); }
        });
        acts.appendChild(copyBtn);
        box.appendChild(acts);
      } else {
        const name = document.createElement("div");
        const diskTag = it.storage === "disk" ? " · Disk" : "";
        const folderTag = it.folderSaved ? ` · Saved in ${it.folderLabel || "OpenTransfer"}/` : "";
        name.textContent = `${it.fileName} (${formatBytes(it.fileSize)}${diskTag}${folderTag})`;
        box.appendChild(name);
        if (it.mime && it.mime.startsWith("image/")) {
          const img = document.createElement("img");
          img.className = "recv-thumb";
          img.src = it.url;
          img.alt = it.fileName;
          box.appendChild(img);
        }
        const acts = document.createElement("div");
        acts.className = "recv-actions";
        const dl = document.createElement("a");
        dl.className = "btn btn-xs btn-cyan";
        dl.href = it.url;
        dl.download = it.fileName;
        dl.textContent = (it.folderSaved || it.autoDownloaded) ? "Save Again" : "Download File";
        acts.appendChild(dl);
        if (typeof navigator.share === "function" && typeof navigator.canShare === "function") {
          const shareBtn = document.createElement("button");
          shareBtn.type = "button";
          shareBtn.className = "btn btn-xs btn-ghost";
          shareBtn.textContent = "Save to Files";
          shareBtn.addEventListener("click", async () => {
            try {
              const b = await fetch(it.url).then((r) => r.blob());
              const f = new File([b], it.fileName, { type: it.mime || "application/octet-stream" });
              if (navigator.canShare({ files: [f] })) {
                await navigator.share({ files: [f], title: it.fileName });
              } else {
                toast("Tap Save Again to download", "info");
              }
            } catch (err) {
              if (!err || err.name !== "AbortError") toast("Could not open share sheet", "err");
            }
          });
          acts.appendChild(shareBtn);
        }
        box.appendChild(acts);
      }
      recvList.appendChild(box);
    });
  }

  function updateRoomUI() {
    if (state.room) {
      roomChipLabel.textContent = `Room: ${state.room}`;
      roomBtn.classList.add("active");
      const anyLan = state.peers.some((p) => p.sameLan);
      const anyRemote = state.peers.some((p) => !p.sameLan);
      if (anyLan && anyRemote) {
        selfScopeLabel.textContent = `Wi-Fi + Room ${state.room} (4G/5G enabled)`;
      } else if (anyLan) {
        selfScopeLabel.textContent = `Same Wi-Fi · Room ${state.room}`;
      } else {
        selfScopeLabel.textContent = `Room ${state.room} (cross-network · works on 4G/5G)`;
      }
    } else {
      roomChipLabel.textContent = "Pair Across Networks";
      roomBtn.classList.remove("active");
      selfScopeLabel.textContent = "Same Wi-Fi auto-discovery";
    }
  }

  function renderRoomModal() {
    if (state.room) {
      joinRoomPane.classList.add("hidden");
      activeRoomPane.classList.remove("hidden");
      const shareUrl = `${location.origin}/?room=${encodeURIComponent(state.room)}`;
      roomCodeBig.textContent = state.room;
      roomShareUrl.textContent = shareUrl;
      roomQrImg.src = `/api/qr?url=${encodeURIComponent(shareUrl)}`;
    } else {
      activeRoomPane.classList.add("hidden");
      joinRoomPane.classList.remove("hidden");
    }
  }

  document.addEventListener("visibilitychange", () => {
    if (document.visibilityState === "visible") ensureFreshConnection();
  });
  window.addEventListener("pageshow", ensureFreshConnection);
  window.addEventListener("online", handleNetworkSwitch);
  window.addEventListener("offline", handleNetworkSwitch);
  if (navigator.connection && typeof navigator.connection.addEventListener === "function") {
    navigator.connection.addEventListener("change", handleNetworkSwitch);
  }

  rescanBtn.addEventListener("click", () => {
    teardownAllPeers();
    state.lastRadarSig = "";
    ensureFreshConnection();
    toast("Scanning network…", "info");
  });
  sendMsgBtn.addEventListener("click", sendTextToSelected);
  cancelSendBtn.addEventListener("click", cancelActiveOutgoing);
  filePicker.addEventListener("change", () => sendFilesToSelected(filePicker.files));
  closeSendPanel.addEventListener("click", () => { state.selectedPeerId = null; sendPanel.classList.add("hidden"); renderRadar(); });
  function releaseReceivedResources() {
    for (const it of state.received) {
      if (it.url) {
        try { URL.revokeObjectURL(it.url); } catch {}
      }
      if (it.opfsName) {
        opfsStore.deleteFile(it.opfsName);
      }
    }
    state.received = [];
  }

  window.addEventListener("beforeunload", () => {
    for (const [id, item] of state.incomingFiles.entries()) {
      if (item.useOpfs) opfsStore.abort(id, item.opfsName);
    }
    releaseReceivedResources();
  });

  saveFolderBtn.addEventListener("click", () => {
    if (HAS_DIR_PICKER && state.saveDirHandle && state.saveDirPerm === "granted") {
      folderModal.classList.remove("hidden");
      return;
    }
    pickOrEnableOpenTransferFolder();
  });

  chooseFolderModalBtn.addEventListener("click", pickOrEnableOpenTransferFolder);

  forgetFolderBtn.addEventListener("click", async () => {
    state.saveDirHandle = null;
    state.saveDirPerm = "none";
    await idbClearDirHandle();
    updateFolderUI();
    folderModal.classList.add("hidden");
    toast("Reset to browser default Downloads folder", "info");
  });

  function updateAutoSaveUI() {
    autoSaveBtn.classList.toggle("active", state.autoDownload);
    autoSaveBtn.textContent = state.autoDownload ? "Auto-save: ON" : "Auto-save: OFF";
  }

  autoSaveBtn.addEventListener("click", () => {
    state.autoDownload = !state.autoDownload;
    try { localStorage.setItem("ot_auto_download", state.autoDownload ? "1" : "0"); } catch {}
    updateAutoSaveUI();
    toast(
      state.autoDownload ? "Incoming files will auto-download" : "Auto-download turned off",
      "info"
    );
  });

  clearRecvBtn.addEventListener("click", () => {
    releaseReceivedResources();
    recvCount.textContent = "0";
    recvList.textContent = "";
    const empty = document.createElement("div");
    empty.className = "recv-empty";
    empty.textContent = "Nothing received yet. Tap any glowing device above to send!";
    recvList.appendChild(empty);
  });
  roomBtn.addEventListener("click", () => {
    state.autoCloseOnRoomPeer = false;
    state.pendingJoinClose = false;
    renderRoomModal();
    roomModal.classList.remove("hidden");
  });
  document.querySelectorAll("[data-close]").forEach((el) => el.addEventListener("click", () => $(el.dataset.close).classList.add("hidden")));
  createRoomBtn.addEventListener("click", async () => {
    const r = await fetch("/api/new-room").then((x) => x.json());
    if (state.ws && state.ws.readyState === WebSocket.OPEN) {
      state.pendingJoinClose = false;
      state.autoCloseOnRoomPeer = true;
      state.ws.send(JSON.stringify({ type: "join-room", room: r.room }));
    }
  });
  joinForm.addEventListener("submit", (e) => {
    e.preventDefault();
    const code = joinCodeInput.value.trim();
    if (code && state.ws && state.ws.readyState === WebSocket.OPEN) {
      state.pendingJoinClose = true;
      state.autoCloseOnRoomPeer = false;
      state.ws.send(JSON.stringify({ type: "join-room", room: code }));
    }
  });
  leaveRoomBtn.addEventListener("click", () => {
    if (state.ws && state.ws.readyState === WebSocket.OPEN) {
      state.ws.send(JSON.stringify({ type: "leave-room" }));
    }
  });
  copyRoomLinkBtn.addEventListener("click", async () => {
    try { await navigator.clipboard.writeText(roomShareUrl.textContent); toast("Copied invite link!", "ok"); }
    catch { toast(roomShareUrl.textContent, "info"); }
  });
  renameBtn.addEventListener("click", () => {
    const next = prompt("Name this device:", state.self ? state.self.name : "");
    if (next && next.trim()) {
      try { localStorage.setItem("ot_name", next.trim()); } catch {}
      if (state.ws && state.ws.readyState === WebSocket.OPEN) {
        state.ws.send(JSON.stringify({ type: "rename", name: next.trim() }));
      }
      selfNameLabel.textContent = next.trim();
      selfNameChip.textContent = next.trim();
    }
  });

  updateAutoSaveUI();
  restoreSavedFolderHandle();
  selfAvatar.appendChild(deviceSvg(deviceKind));
  connect(false);
})();
