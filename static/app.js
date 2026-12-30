(() => {
  "use strict";

  const CHUNK_SIZE = 48 * 1024;
  const LAN_CONNECT_TIMEOUT_MS = 3500;
  const REMOTE_CONNECT_TIMEOUT_MS = 2200;
  const PING_INTERVAL_MS = 3500;
  const PONG_TIMEOUT_MS = 12000;
  const PEER_STALE_UI_MS = 9500;
  const INCOMING_STALE_MS = 18000;
  const IS_IOS = /iPhone|iPad|iPod/i.test(navigator.userAgent || "")
    || (navigator.platform === "MacIntel" && navigator.maxTouchPoints > 1);
  const IS_MOBILE = IS_IOS || /Android|Mobile/i.test(navigator.userAgent || "");
  const DONE_BANNER_HOLD_MS = 2800;
  const RING_CIRCUMFERENCE = 2 * Math.PI * 76; // 477.52...
  const HAS_E2E = Boolean(window.crypto && crypto.subtle);
  const OPFS_DIR = "opentransfer-tmp";
  const HAS_DIR_PICKER = typeof window.showDirectoryPicker === "function";
  const IDB_NAME = "opentransfer-prefs";
  const IDB_STORE = "handles";
  const IDB_DIR_KEY = "saveDir";

  // ---------- IndexedDB Folder Handle Persistence ----------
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
    } catch { return null; }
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

  // ---------- OPFS Disk Streaming Worker (iOS Safari 15.2+ & Desktop) ----------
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
          const stale = [];
          for await (const [name] of dir.entries()) stale.push(name);
          for (const name of stale) { try { await dir.removeEntry(name); } catch {} }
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
          const fh = await dir.getFileHandle(msg.opfsName, { create: true });
          if (typeof fh.createSyncAccessHandle === "function") {
            const sh = await fh.createSyncAccessHandle();
            sh.truncate(0);
            writers.set(msg.id, { mode: "sync", handle: sh, opfsName: msg.opfsName, offset: 0 });
          } else {
            const w = await fh.createWritable();
            writers.set(msg.id, { mode: "writable", handle: w, opfsName: msg.opfsName, offset: 0 });
          }
          self.postMessage({ cmd: "opened", id: msg.id, ok: true, opfsName: msg.opfsName });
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
          if (entry.mode === "sync") entry.handle.write(view, { at: entry.offset });
          else await entry.handle.write(view);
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
        worker.onerror = () => { available = false; initDone = true; };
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

  // ---------- Device Identity ----------
  const ua = navigator.userAgent || "";
  const isIOS = /iPhone|iPad|iPod/i.test(ua);
  const isAndroid = /Android/i.test(ua);
  const deviceKind = isIOS || isAndroid ? "mobile" : /iPad/i.test(ua) ? "tablet" : "desktop";
  const osLabel = isIOS ? "iOS" : isAndroid ? "Android" : /Win/i.test(ua) ? "Windows" : /Mac/i.test(ua) ? "macOS" : "Linux";

  function getOrCreateDeviceId() {
    const valid = (v) => v && /^[A-Za-z0-9_-]{4,64}$/.test(v);
    try {
      const v = localStorage.getItem("ot_device_id");
      if (valid(v)) return v;
    } catch {}
    try {
      const v = sessionStorage.getItem("ot_device_id");
      if (valid(v)) return v;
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

  // ---------- State ----------
  const state = {
    theme: (() => {
      try {
        const t = localStorage.getItem("ot_theme");
        return t === "dark" ? "dark" : "light";
      } catch { return "light"; }
    })(),
    ws: null,
    wsRetry: 0,
    reconnectTimer: null,
    pingTimer: null,
    lastPingSentAt: 0,
    lastPongAt: 0,
    pingMs: null,
    lastSpeedBps: 0,
    self: null,
    peers: [],
    publicIpv4: null,
    ipv4CheckSeq: 0,
    iceServers: [{ urls: ["stun:stun.l.google.com:19302"] }],
    turnConfigured: false,
    room: new URLSearchParams(location.search).get("room") || null,
    selectedPeerId: null,
    sendToAll: false,
    pcs: new Map(),
    dcs: new Map(),
    makingOffer: new Map(),
    pendingIce: new Map(),
    connTypes: new Map(),
    autoTried: new Set(),
    connectTimers: new Map(),
    renegotiateTimers: new Map(),
    peerLastHeard: new Map(),
    peerStale: new Set(),
    lanProbeState: "pending",
    lanChannel: null,
    lastRadarSig: "",
    sameLanByPeer: new Map(),
    incomingFiles: new Map(),
    incomingEls: new Map(),
    cancelledOutgoing: new Set(),
    activeOutgoing: null, // { id, peerId, name, transport }
    cancelBatch: false,
    transferPaused: false,
    pauseWaiters: [],
    xferMinimized: false,
    relayKeys: new Map(),
    relayKeyWaiters: new Map(),
    relayPubSent: new Set(),
    relayRecvQueue: new Map(),
    autoDownload: (() => {
      try {
        const v = localStorage.getItem("ot_auto_download");
        return v === null ? true : v === "1";
      } catch { return true; }
    })(),
    allowRelay: (() => {
      try {
        const v = localStorage.getItem("ot_allow_relay");
        return v === null ? true : v === "1";
      } catch { return true; }
    })(),
    saveDirHandle: null,
    saveDirPerm: "none",
    pendingJoinClose: false,
    autoCloseOnRoomPeer: false,
    received: [],
    recentBatchFiles: [],
    batchCompleteTimer: null,
  };

  // ---------- DOM Refs ----------
  const $ = (id) => document.getElementById(id);

  // Theme & Topbar
  const metaThemeColor = $("metaThemeColor");
  const brandBtn = $("brandBtn");
  const roomPillBtn = $("roomPillBtn");
  const roomPillText = $("roomPillText");
  const roomConnText = $("roomConnText");
  const sigDot = $("sigDot");
  const meshStatusText = $("meshStatusText");
  const themeToggleBtn = $("themeToggleBtn");
  const themeIconSun = $("themeIconSun");
  const themeIconMoon = $("themeIconMoon");
  const inviteBtn = $("inviteBtn");
  const settingsBtn = $("settingsBtn");

  // Mobile status & footer
  const mobileRoomTitle = $("mobileRoomTitle");
  const mobileRescanBtn = $("mobileRescanBtn");
  const mobileSigDot = $("mobileSigDot");
  const mobileStatusText = $("mobileStatusText");
  const mobileFooterLabel = $("mobileFooterLabel");
  const mobileFooterValue = $("mobileFooterValue");
  const mobileCopyLinkBtn = $("mobileCopyLinkBtn");

  // Network panel
  const rescanBtn = $("rescanBtn");
  const radarRays = $("radarRays");
  const selfNodeBtn = $("selfNodeBtn");
  const selfAvatar = $("selfAvatar");
  const selfNameLabel = $("selfNameLabel");
  const radarPeersLayer = $("radarPeersLayer");
  const desktopPeersList = $("desktopPeersList");
  const desktopEmptyTip = $("desktopEmptyTip");
  const netMetaAutoSave = $("netMetaAutoSave");
  const netMetaFolder = $("netMetaFolder");
  const netMetaPing = $("netMetaPing");

  // Send panel
  const filePicker = $("filePicker");
  const dropzone = $("dropzone");
  const targetChips = $("targetChips");
  const mobileEmptyHint = $("mobileEmptyHint");
  const textBeamForm = $("textBeamForm");
  const msgInput = $("msgInput");
  const pasteTextBtn = $("pasteTextBtn");
  const sendTextBtn = $("sendTextBtn");

  // Inbox panel
  const recvCount = $("recvCount");
  const recvList = $("recvList");
  const openFolderBtn = $("openFolderBtn");
  const openFolderLabel = $("openFolderLabel");
  const clearRecvBtn = $("clearRecvBtn");
  const autoSaveLabel = $("autoSaveLabel");
  const autoSaveSwitch = $("autoSaveSwitch");

  // Floating incoming overlay
  const incomingOverlay = $("incomingOverlay");
  const incomingOverlayList = $("incomingOverlayList");

  // Active Transfer modal
  const transferModal = $("transferModal");
  const transferBackdrop = $("transferBackdrop");
  const xferHeaderText = $("xferHeaderText");
  const minimizeXferBtn = $("minimizeXferBtn");
  const xferRingFill = $("xferRingFill");
  const xferRingPct = $("xferRingPct");
  const xferCompleteHeading = $("xferCompleteHeading");
  const xferBytesSub = $("xferBytesSub");
  const xferSpeedPill = $("xferSpeedPill");
  const xferRouteText = $("xferRouteText");
  const xferWave = $("xferWave");
  const xferEtaText = $("xferEtaText");
  const xferTrayList = $("xferTrayList");
  const pauseXferBtn = $("pauseXferBtn");
  const cancelXferBtn = $("cancelXferBtn");
  const xferFooterText = $("xferFooterText");

  // Complete modal
  const completeModal = $("completeModal");
  const completeHeaderText = $("completeHeaderText");
  const completeSummarySub = $("completeSummarySub");
  const completeFolderNote = $("completeFolderNote");
  const completeItemsList = $("completeItemsList");
  const completeOpenFolderBtn = $("completeOpenFolderBtn");
  const completeOpenFolderSub = $("completeOpenFolderSub");
  const completeSendMoreBtn = $("completeSendMoreBtn");
  const completeAutoSaveLabel = $("completeAutoSaveLabel");
  const completeAutoSaveSwitch = $("completeAutoSaveSwitch");
  const completeFooterText = $("completeFooterText");

  // Room modal
  const roomModal = $("roomModal");
  const activeRoomPane = $("activeRoomPane");
  const joinRoomPane = $("joinRoomPane");
  const roomQrImg = $("roomQrImg");
  const roomCodeBig = $("roomCodeBig");
  const roomShareUrl = $("roomShareUrl");
  const copyRoomLinkBtn = $("copyRoomLinkBtn");
  const leaveRoomBtn = $("leaveRoomBtn");
  const createRoomBtn = $("createRoomBtn");
  const joinForm = $("joinForm");
  const joinCodeInput = $("joinCodeInput");

  // Settings modal
  const settingsModal = $("settingsModal");
  const settingsDeviceName = $("settingsDeviceName");
  const settingsDeviceMeta = $("settingsDeviceMeta");
  const renameBtn = $("renameBtn");
  const settingsThemeDesc = $("settingsThemeDesc");
  const themeLightBtn = $("themeLightBtn");
  const themeDarkBtn = $("themeDarkBtn");
  const settingsAutoSaveSwitch = $("settingsAutoSaveSwitch");
  const settingsRelaySwitch = $("settingsRelaySwitch");
  const settingsRelayDesc = $("settingsRelayDesc");
  const settingsFolderDesc = $("settingsFolderDesc");
  const settingsFolderBtn = $("settingsFolderBtn");
  const settingsPingStat = $("settingsPingStat");

  // Folder guide modal
  const folderModal = $("folderModal");
  const chooseFolderModalBtn = $("chooseFolderModalBtn");
  const forgetFolderBtn = $("forgetFolderBtn");
  const toastStack = $("toastStack");

  // ---------- Helpers ----------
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
    if (seconds < 1) return "<1s remaining";
    if (seconds < 60) return `${Math.ceil(seconds)} seconds remaining`;
    const m = Math.floor(seconds / 60);
    const s = Math.ceil(seconds % 60);
    return `${m}m ${s}s remaining`;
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

  function peerName(id) {
    const p = state.peers.find((x) => x.id === id);
    return p ? p.name : "Peer";
  }

  function deviceSvg(kind) {
    const NS = "http://www.w3.org/2000/svg";
    const svg = document.createElementNS(NS, "svg");
    svg.setAttribute("viewBox", "0 0 24 24");
    svg.setAttribute("fill", "none");
    svg.setAttribute("stroke", "currentColor");
    svg.setAttribute("stroke-width", "1.9");
    svg.setAttribute("stroke-linecap", "round");
    svg.setAttribute("stroke-linejoin", "round");
    if (kind === "mobile" || kind === "tablet") {
      const r = document.createElementNS(NS, "rect");
      r.setAttribute("x", "6"); r.setAttribute("y", "2");
      r.setAttribute("width", "12"); r.setAttribute("height", "20"); r.setAttribute("rx", "2.5");
      const l = document.createElementNS(NS, "line");
      l.setAttribute("x1", "11"); l.setAttribute("y1", "18"); l.setAttribute("x2", "13"); l.setAttribute("y2", "18");
      svg.appendChild(r); svg.appendChild(l);
    } else {
      const r = document.createElementNS(NS, "rect");
      r.setAttribute("x", "2"); r.setAttribute("y", "3");
      r.setAttribute("width", "20"); r.setAttribute("height", "14"); r.setAttribute("rx", "2");
      const b = document.createElementNS(NS, "line");
      b.setAttribute("x1", "8"); b.setAttribute("y1", "21"); b.setAttribute("x2", "16"); b.setAttribute("y2", "21");
      const s = document.createElementNS(NS, "line");
      s.setAttribute("x1", "12"); s.setAttribute("y1", "17"); s.setAttribute("x2", "12"); s.setAttribute("y2", "21");
      svg.appendChild(r); svg.appendChild(b); svg.appendChild(s);
    }
    return svg;
  }

  function fileIconEmoji(mime, name) {
    const m = String(mime || "").toLowerCase();
    const n = String(name || "").toLowerCase();
    if (m.startsWith("image/")) return "🖼️";
    if (m.startsWith("video/")) return "🎬";
    if (m.startsWith("audio/")) return "🎵";
    if (n.endsWith(".zip") || n.endsWith(".rar") || n.endsWith(".7z")) return "🗜️";
    if (n.endsWith(".pdf")) return "📄";
    return "📁";
  }

  function routeDisplay(status) {
    switch (status) {
      case "lan": return { cls: "lan", short: "LAN", label: "Direct Local P2P" };
      case "p2p": return { cls: "p2p", short: "P2P", label: "Direct P2P" };
      case "relay": return { cls: "relay", short: "Relay", label: HAS_E2E ? "E2E Relay" : "Relay" };
      case "connecting": return { cls: "connecting", short: "Sync", label: "Connecting…" };
      case "stale": return { cls: "stale", short: "Stale", label: "Heartbeat Dropped" };
      case "wifi": return { cls: "lan", short: "LAN", label: "Same Wi-Fi" };
      case "remote":
      default: return { cls: "p2p", short: "P2P", label: "Remote" };
    }
  }

  function getPeerStatus(peer) {
    if (!peer) return "remote";
    if (state.peerStale.has(peer.id)) return "stale";
    const dc = state.dcs.get(peer.id);
    if (dc && dc.readyState === "open") {
      const verified = state.connTypes.get(peer.id);
      if (verified === "relay") return "relay";
      if (verified === "lan" || peer.sameLan) return "lan";
      return "p2p";
    }
    const ct = state.connTypes.get(peer.id);
    if (ct === "relay") return "relay";
    if (ct === "connecting") return "connecting";
    return peer.sameLan ? "wifi" : "remote";
  }

  // ---------- Theme System ----------
  function applyTheme(theme) {
    state.theme = theme === "dark" ? "dark" : "light";
    document.documentElement.classList.add("theme-switching");
    document.documentElement.setAttribute("data-theme", state.theme);
    try { localStorage.setItem("ot_theme", state.theme); } catch {}
    metaThemeColor.setAttribute("content", state.theme === "dark" ? "#0B0F19" : "#F6F7F4");
    themeIconSun.classList.toggle("hidden", state.theme === "dark");
    themeIconMoon.classList.toggle("hidden", state.theme !== "dark");
    themeLightBtn.classList.toggle("active", state.theme === "light");
    themeDarkBtn.classList.toggle("active", state.theme === "dark");
    settingsThemeDesc.textContent = state.theme === "dark"
      ? "Midnight Blue-Black & Sage"
      : "Light Sage & Seafoam";
    requestAnimationFrame(() => requestAnimationFrame(() => {
      document.documentElement.classList.remove("theme-switching");
    }));
  }

  // ---------- Status / Room / Preferences UI ----------
  function syncSelfLabels() {
    const nm = state.self ? state.self.name : "You";
    selfNameLabel.textContent = nm === "You" ? "You" : `${nm} (You)`;
    settingsDeviceName.textContent = nm;
    settingsDeviceMeta.textContent = `${osLabel} • ${deviceKind}`;
  }

  function renderStatusUI() {
    const code = state.room;
    const online = state.ws && state.ws.readyState === WebSocket.OPEN;
    const anyPeer = state.peers.length > 0;
    const allLan = anyPeer && state.peers.every((p) => p.sameLan);

    sigDot.className = `status-dot ${online ? "online" : "offline"}`;
    mobileSigDot.className = `status-dot ${online ? "online" : "offline"}`;

    if (code) {
      roomPillText.textContent = `Room: ${code}`;
      roomConnText.textContent = anyPeer ? "Connected" : "Waiting";
      mobileRoomTitle.textContent = `Room: ${code} • ${anyPeer ? "Connected" : "Waiting"}`;
      mobileFooterLabel.textContent = "Room Code:";
      mobileFooterValue.textContent = code;
      joinRoomPane.classList.add("hidden");
      activeRoomPane.classList.remove("hidden");
      const shareUrl = `${location.origin}/?room=${encodeURIComponent(code)}`;
      roomCodeBig.textContent = code;
      roomShareUrl.textContent = shareUrl;
      const qrSrc = `/api/qr?url=${encodeURIComponent(shareUrl)}`;
      if (!roomQrImg.getAttribute("src") || !roomQrImg.getAttribute("src").includes(encodeURIComponent(shareUrl))) {
        roomQrImg.src = qrSrc;
      }
    } else {
      roomPillText.textContent = "Same Wi-Fi";
      roomConnText.textContent = anyPeer ? `${state.peers.length} Nearby` : "Auto-Discovery";
      mobileRoomTitle.textContent = anyPeer ? `Same Wi-Fi • ${state.peers.length} Connected` : "Same Wi-Fi • Auto-Discovery";
      mobileFooterLabel.textContent = "Mode:";
      mobileFooterValue.textContent = "Same Wi-Fi";
      activeRoomPane.classList.add("hidden");
      joinRoomPane.classList.remove("hidden");
    }

    const speedPart = state.lastSpeedBps > 0 ? ` • ${formatBytes(state.lastSpeedBps)}/s` : "";
    if (!online) {
      meshStatusText.textContent = navigator.onLine ? "Reconnecting…" : "Offline";
      mobileStatusText.textContent = navigator.onLine ? "Reconnecting…" : "Offline";
    } else if (anyPeer && !allLan) {
      const lanNote = state.lanProbeState === "isolated" ? " • Router Isolated" : "";
      meshStatusText.textContent = `Cross-Network P2P${lanNote}${speedPart}`;
      mobileStatusText.textContent = `Ready • ${code ? `Room ${code}` : "P2P + Relay"}`.trim();
    } else {
      const probeTag = state.lanProbeState === "isolated" ? " (Relay Ready)" : " (Wi-Fi)";
      meshStatusText.textContent = `Local P2P Mesh${probeTag}${speedPart}`;
      mobileStatusText.textContent = anyPeer
        ? (state.lanProbeState === "isolated" ? "Ready • Room Presence + Relay" : "Ready • Same Wi-Fi")
        : "Scanning Same Wi-Fi…";
    }

    xferFooterText.textContent = code ? `Room Code: ${code} • Secure P2P` : "Same Wi-Fi • Secure P2P";
    completeFooterText.textContent = code ? `Room Code: ${code} • Secure P2P` : "Same Wi-Fi • Secure P2P";
  }

  function updateToggleUI() {
    const on = state.autoDownload;
    [autoSaveSwitch, completeAutoSaveSwitch, settingsAutoSaveSwitch].forEach((sw) => {
      sw.classList.toggle("on", on);
      sw.setAttribute("aria-checked", on ? "true" : "false");
    });
    autoSaveLabel.innerHTML = `Auto-Save to Downloads: <strong>${on ? "ON" : "OFF"}</strong>`;
    completeAutoSaveLabel.innerHTML = `Auto-save downloads: <strong>${on ? "ON" : "OFF"}</strong>`;
    netMetaAutoSave.textContent = `Auto-Save: ${on ? "ON" : "OFF"}`;

    const rel = state.allowRelay;
    settingsRelaySwitch.classList.toggle("on", rel);
    settingsRelaySwitch.setAttribute("aria-checked", rel ? "true" : "false");
    settingsRelayDesc.textContent = rel
      ? (HAS_E2E ? "E2E Encrypted Fallback Active" : "Relay Fallback Active")
      : "Direct WebRTC P2P Only";
  }

  function toggleAutoSave() {
    state.autoDownload = !state.autoDownload;
    try { localStorage.setItem("ot_auto_download", state.autoDownload ? "1" : "0"); } catch {}
    updateToggleUI();
    toast(state.autoDownload ? "Auto-Save turned ON" : "Auto-Save turned OFF", "info");
  }

  function toggleAllowRelay() {
    state.allowRelay = !state.allowRelay;
    try { localStorage.setItem("ot_allow_relay", state.allowRelay ? "1" : "0"); } catch {}
    updateToggleUI();
    toast(
      state.allowRelay ? "Encrypted remote relay enabled" : "Direct P2P only — relay disabled",
      "info"
    );
  }

  // ---------- Folder Saving (Desktop OpenTransfer\ + Mobile Guide) ----------
  function sanitizeFileName(name) {
    const raw = String(name || "download").replace(/[\\/:*?"<>|\u0000-\u001f]+/g, "_").trim();
    return raw || "download";
  }

  async function resolveOpenTransferDir(rootHandle) {
    if (!rootHandle) return null;
    if (String(rootHandle.name || "").toLowerCase() === "opentransfer") return rootHandle;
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
      if (typeof blob.stream === "function") await blob.stream().pipeTo(writable);
      else { await writable.write(blob); await writable.close(); }
      return { saved: true, savedName, folderLabel: targetDir.name || "OpenTransfer" };
    } catch { return { saved: false, reason: "error" }; }
  }

  function updateFolderUI() {
    if (!HAS_DIR_PICKER) {
      openFolderLabel.textContent = "Folder Guide";
      netMetaFolder.textContent = "Downloads (Default)";
      settingsFolderDesc.textContent = "Default Downloads (tap for guide)";
      completeOpenFolderSub.textContent = "view mobile folder guide";
      chooseFolderModalBtn.classList.add("hidden");
      forgetFolderBtn.classList.add("hidden");
      return;
    }
    chooseFolderModalBtn.classList.remove("hidden");
    if (state.saveDirHandle && state.saveDirPerm === "granted") {
      openFolderLabel.textContent = "OpenTransfer\\ Folder ✓";
      netMetaFolder.textContent = "Downloads\\OpenTransfer\\";
      settingsFolderDesc.textContent = "Saving to Downloads\\OpenTransfer\\";
      completeOpenFolderSub.textContent = "Downloads\\OpenTransfer\\";
      forgetFolderBtn.classList.remove("hidden");
    } else if (state.saveDirHandle && state.saveDirPerm === "prompt") {
      openFolderLabel.textContent = "Enable OpenTransfer\\";
      netMetaFolder.textContent = "Permission needed";
      settingsFolderDesc.textContent = "Tap to re-enable folder access";
      completeOpenFolderSub.textContent = "re-enable folder";
      forgetFolderBtn.classList.remove("hidden");
    } else {
      openFolderLabel.textContent = "Set OpenTransfer Folder";
      netMetaFolder.textContent = "Downloads (Default)";
      settingsFolderDesc.textContent = "Browser default (tap to isolate)";
      completeOpenFolderSub.textContent = "choose local folder";
      forgetFolderBtn.classList.add("hidden");
    }
  }

  async function restoreSavedFolderHandle() {
    if (!HAS_DIR_PICKER) { updateFolderUI(); return; }
    const handle = await idbGetDirHandle();
    if (handle) {
      state.saveDirHandle = handle;
      try {
        const perm = await handle.queryPermission({ mode: "readwrite" });
        state.saveDirPerm = perm === "granted" ? "granted" : "prompt";
      } catch { state.saveDirPerm = "prompt"; }
    }
    updateFolderUI();
  }

  async function pickOrEnableOpenTransferFolder() {
    if (!HAS_DIR_PICKER) { folderModal.classList.remove("hidden"); return; }
    if (state.saveDirHandle && state.saveDirPerm === "prompt") {
      try {
        const perm = await state.saveDirHandle.requestPermission({ mode: "readwrite" });
        if (perm === "granted") {
          await resolveOpenTransferDir(state.saveDirHandle);
          state.saveDirPerm = "granted";
          updateFolderUI();
          folderModal.classList.add("hidden");
          toast("Saving directly to OpenTransfer\\ folder!", "ok");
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

  // ---------- Radar + Device Lists + Target Chips ----------
  function ensureSelection() {
    if (!state.peers.length) {
      state.selectedPeerId = null;
      state.sendToAll = false;
      return;
    }
    if (state.sendToAll && state.peers.length < 2) {
      state.sendToAll = false;
    }
    if (!state.sendToAll && (!state.selectedPeerId || !state.peers.some((p) => p.id === state.selectedPeerId))) {
      state.selectedPeerId = state.peers[0].id;
    }
  }

  function renderPeersUI() {
    ensureSelection();
    const isPhone = window.innerWidth < 768;
    const sig = `${isPhone ? 1 : 0}|${state.sendToAll ? 1 : 0}|${state.selectedPeerId || ""}|` + state.peers.map((p) => {
      const d = routeDisplay(getPeerStatus(p));
      return `${p.id}:${p.name}:${p.deviceKind}:${p.sameLan ? 1 : 0}:${d.cls}:${state.peerStale.has(p.id) ? 1 : 0}`;
    }).join(";");
    if (sig === state.lastRadarSig) return;
    state.lastRadarSig = sig;

    // Toggle empty hints & hide empty wide target strip
    desktopEmptyTip.classList.toggle("hidden", state.peers.length > 0);
    mobileEmptyHint.classList.toggle("hidden", state.peers.length > 0);
    const tCard = targetChips.closest(".targets-card");
    if (tCard) tCard.classList.toggle("no-peers", state.peers.length === 0);

    // 1. Orbital Radar (Phone, Tablet & Desktop)
    radarPeersLayer.textContent = "";
    radarRays.textContent = "";
    const slots = isPhone
      ? [
          { x: 22, y: 28 }, { x: 78, y: 28 }, { x: 18, y: 60 },
          { x: 82, y: 60 }, { x: 50, y: 16 }, { x: 50, y: 34 },
        ]
      : [
          { x: 22, y: 30 }, { x: 78, y: 30 }, { x: 22, y: 74 }, { x: 78, y: 74 },
          { x: 50, y: 16 }, { x: 14, y: 52 }, { x: 86, y: 52 }, { x: 50, y: 84 },
        ];
    const NS = "http://www.w3.org/2000/svg";
    state.peers.slice(0, slots.length).forEach((p, idx) => {
      const pos = slots[idx];
      const st = getPeerStatus(p);
      const d = routeDisplay(st);
      const selected = state.sendToAll || state.selectedPeerId === p.id;

      const line = document.createElementNS(NS, "line");
      line.setAttribute("x1", "50");
      line.setAttribute("y1", "50");
      line.setAttribute("x2", String(pos.x));
      line.setAttribute("y2", String(pos.y));
      line.setAttribute("stroke", st === "stale" ? "#d4a359" : (selected ? "var(--accent)" : "var(--border-strong)"));
      line.setAttribute("stroke-width", selected ? "1.1" : "0.65");
      line.setAttribute("stroke-dasharray", st === "stale" ? "2 2" : "none");
      line.setAttribute("stroke-opacity", selected ? "0.9" : "0.6");
      radarRays.appendChild(line);

      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = `radar-peer${selected ? " selected" : ""}`;
      btn.style.left = `${pos.x}%`;
      btn.style.top = `${pos.y}%`;
      btn.addEventListener("click", () => {
        if (st === "stale") {
          reconnectPeer(p.id);
          return;
        }
        state.sendToAll = false;
        state.selectedPeerId = p.id;
        renderPeersUI();
        filePicker.click();
      });

      const circle = document.createElement("div");
      circle.className = `node-circle ${d.cls}`;
      circle.appendChild(deviceSvg(p.deviceKind));
      const cap = document.createElement("span");
      cap.className = "node-caption";
      cap.textContent = p.name;
      const modePill = document.createElement("span");
      modePill.className = `node-mode-pill ${d.cls}`;
      modePill.textContent = d.short;

      btn.appendChild(circle);
      btn.appendChild(cap);
      btn.appendChild(modePill);
      radarPeersLayer.appendChild(btn);
    });

    // 2. Column 1 Quick Device Cards (Tablet & Desktop)
    desktopPeersList.textContent = "";
    state.peers.forEach((p) => {
      const st = getPeerStatus(p);
      const d = routeDisplay(st);
      const isStale = st === "stale";
      const selected = state.sendToAll || state.selectedPeerId === p.id;

      const wrap = document.createElement("div");
      wrap.className = "peer-row-wrap";

      const row = document.createElement("button");
      row.type = "button";
      row.className = `peer-row-card${selected ? " selected" : ""}${isStale ? " stale" : ""}`;
      row.addEventListener("click", () => {
        state.sendToAll = false;
        state.selectedPeerId = p.id;
        renderPeersUI();
        filePicker.click();
      });
      const ic = document.createElement("div");
      ic.className = "peer-row-icon";
      ic.appendChild(deviceSvg(p.deviceKind));
      const meta = document.createElement("div");
      meta.className = "peer-row-meta";
      const nm = document.createElement("div");
      nm.className = "peer-row-name";
      nm.textContent = p.name;
      const sb = document.createElement("div");
      sb.className = "peer-row-sub";
      sb.textContent = isStale ? "Heartbeat dropped" : `${d.short} • ${d.label}`;
      meta.appendChild(nm);
      meta.appendChild(sb);
      row.appendChild(ic);
      row.appendChild(meta);
      wrap.appendChild(row);

      if (isStale || st === "relay") {
        const recBtn = document.createElement("button");
        recBtn.type = "button";
        recBtn.className = "peer-reconnect-btn";
        recBtn.title = "Reconnect Peer (try direct WebRTC)";
        recBtn.textContent = isStale ? "Reconnect" : "Retry P2P";
        recBtn.addEventListener("click", (ev) => {
          ev.stopPropagation();
          reconnectPeer(p.id);
        });
        wrap.appendChild(recBtn);
      }

      desktopPeersList.appendChild(wrap);
    });

    // 3. One-Tap Target Chips (Phone, Tablet & Desktop)
    targetChips.textContent = "";
    state.peers.forEach((p) => {
      const st = getPeerStatus(p);
      const d = routeDisplay(st);
      const isStale = st === "stale";
      const selected = !state.sendToAll && state.selectedPeerId === p.id;
      const chip = document.createElement("button");
      chip.type = "button";
      chip.className = `target-chip${selected ? " selected" : ""}${isStale ? " stale" : ""}`;
      chip.appendChild(deviceSvg(p.deviceKind));
      const span = document.createElement("span");
      span.textContent = `${p.name} · ${d.short}`;
      const dot = document.createElement("span");
      dot.className = `chip-route-dot ${d.cls}`;
      chip.appendChild(span);
      chip.appendChild(dot);
      chip.addEventListener("click", () => {
        state.sendToAll = false;
        state.selectedPeerId = p.id;
        renderPeersUI();
        toast(`Selected ${p.name} (${d.label})`, "info");
      });
      targetChips.appendChild(chip);

      if (isStale) {
        const rec = document.createElement("button");
        rec.type = "button";
        rec.className = "chip-reconnect-btn";
        rec.textContent = `Reconnect ${p.name}`;
        rec.addEventListener("click", () => reconnectPeer(p.id));
        targetChips.appendChild(rec);
      }
    });

    if (state.peers.length >= 2) {
      const allChip = document.createElement("button");
      allChip.type = "button";
      allChip.className = `target-chip all-chip${state.sendToAll ? " selected" : ""}`;
      allChip.textContent = `Send to All (${state.peers.length})`;
      allChip.addEventListener("click", () => {
        state.sendToAll = !state.sendToAll;
        renderPeersUI();
        toast(state.sendToAll ? `Sending to all ${state.peers.length} devices` : `Selected ${peerName(state.selectedPeerId)}`, "info");
      });
      targetChips.appendChild(allChip);
    }
  }

  // ---------- Networking / Signaling / E2E Relay ----------
  function clearConnectTimer(peerId) {
    const t = state.connectTimers.get(peerId);
    if (t) { clearTimeout(t); state.connectTimers.delete(peerId); }
  }

  function clearRenegotiateTimer(peerId) {
    const t = state.renegotiateTimers.get(peerId);
    if (t) { clearTimeout(t); state.renegotiateTimers.delete(peerId); }
  }

  function isPeerInActiveTransfer(peerId) {
    if (state.activeOutgoing && state.activeOutgoing.peerId === peerId) return true;
    for (const item of state.incomingFiles.values()) {
      if (item.fromId === peerId) return true;
    }
    return false;
  }

  function scheduleAutoRenegotiate(peerId, delayMs = 1500) {
    if (!peerId || state.renegotiateTimers.has(peerId)) return;
    const timer = setTimeout(() => {
      state.renegotiateTimers.delete(peerId);
      const stillHere = state.peers.some((p) => p.id === peerId);
      if (!stillHere || isPeerInActiveTransfer(peerId)) return;
      const dc = state.dcs.get(peerId);
      if (dc && dc.readyState === "open") return;
      if (!state.ws || state.ws.readyState !== WebSocket.OPEN) return;
      state.autoTried.delete(peerId);
      if (state.self && state.self.id > peerId) {
        state.autoTried.add(peerId);
        initiateDirectConnection(peerId);
      }
    }, delayMs);
    state.renegotiateTimers.set(peerId, timer);
  }

  function reconnectPeer(peerId, notifyRemote = true) {
    if (!peerId) return;
    clearRenegotiateTimer(peerId);
    state.peerStale.delete(peerId);
    state.peerLastHeard.set(peerId, Date.now());
    teardownPeer(peerId, true);
    state.lastRadarSig = "";
    renderPeersUI();
    if (notifyRemote && state.ws && state.ws.readyState === WebSocket.OPEN) {
      try { state.ws.send(JSON.stringify({ type: "reconnect", to: peerId })); } catch {}
    }
    if (state.ws && state.ws.readyState === WebSocket.OPEN) {
      try { state.ws.send(JSON.stringify({ type: "refresh" })); } catch {}
    }
    state.autoTried.add(peerId);
    initiateDirectConnection(peerId);
    toast(`Reconnecting to ${peerName(peerId)}…`, "info");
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

  function settlePeerOnRelay(peerId, notifyPeer = true) {
    clearConnectTimer(peerId);
    const dc = state.dcs.get(peerId);
    if (dc && dc.readyState === "open") return;
    if (dc) { try { dc.onopen = null; dc.onmessage = null; dc.onclose = null; dc.close(); } catch {} state.dcs.delete(peerId); }
    const pc = state.pcs.get(peerId);
    if (pc) { try { pc.onicecandidate = null; pc.onnegotiationneeded = null; pc.ondatachannel = null; pc.onconnectionstatechange = null; pc.close(); } catch {} state.pcs.delete(peerId); }
    state.makingOffer.delete(peerId);
    state.pendingIce.delete(peerId);
    state.autoTried.add(peerId);
    if (!state.allowRelay) {
      state.connTypes.delete(peerId);
      renderPeersUI();
      return;
    }
    state.connTypes.set(peerId, "relay");
    if (notifyPeer && state.ws && state.ws.readyState === WebSocket.OPEN) {
      try { sendRelayRaw(peerId, { type: "route-hint", mode: "relay" }); } catch {}
      if (HAS_E2E && !state.relayKeys.has(peerId)) sendRelayPub(peerId, true).catch(() => {});
    }
    renderPeersUI();
  }

  function teardownPeer(peerId, resetAutoTried = false) {
    clearConnectTimer(peerId);
    clearRenegotiateTimer(peerId);
    clearRelayCrypto(peerId);
    const dc = state.dcs.get(peerId);
    if (dc) { try { dc.onopen = null; dc.onmessage = null; dc.onclose = null; dc.close(); } catch {} state.dcs.delete(peerId); }
    const pc = state.pcs.get(peerId);
    if (pc) { try { pc.onicecandidate = null; pc.onnegotiationneeded = null; pc.ondatachannel = null; pc.onconnectionstatechange = null; pc.close(); } catch {} state.pcs.delete(peerId); }
    state.makingOffer.delete(peerId);
    state.pendingIce.delete(peerId);
    state.connTypes.delete(peerId);
    if (resetAutoTried) state.autoTried.delete(peerId);
  }

  function teardownAllPeers() {
    for (const pid of Array.from(new Set([...state.pcs.keys(), ...state.dcs.keys(), ...state.connTypes.keys(), ...state.autoTried]))) {
      teardownPeer(pid, true);
    }
    state.sameLanByPeer.clear();
    state.peerStale.clear();
    state.peerLastHeard.clear();
  }

  async function probeLocalLanCandidates() {
    if (typeof RTCPeerConnection !== "function") {
      state.lanProbeState = "isolated";
      return;
    }
    let foundHost = false;
    let probePc = null;
    try {
      probePc = new RTCPeerConnection({ iceServers: [] });
      probePc.createDataChannel("lan-probe");
      const done = new Promise((resolve) => {
        const timer = setTimeout(resolve, 1400);
        probePc.onicecandidate = (ev) => {
          if (!ev.candidate) { clearTimeout(timer); resolve(); return; }
          const candStr = ev.candidate.candidate || "";
          if (/\btyp host\b/.test(candStr) || /\.local\b/.test(candStr)) foundHost = true;
        };
      });
      const offer = await probePc.createOffer();
      await probePc.setLocalDescription(offer);
      await done;
    } catch {
      foundHost = false;
    } finally {
      if (probePc) { try { probePc.close(); } catch {} }
    }
    state.lanProbeState = foundHost ? "ok" : "isolated";
    renderStatusUI();
  }

  async function refreshIceServers() {
    try {
      const res = await fetch("/api/ice-servers", { cache: "no-store" });
      if (!res.ok) return;
      const data = await res.json();
      if (Array.isArray(data.iceServers) && data.iceServers.length) {
        state.iceServers = data.iceServers;
        state.turnConfigured = Boolean(data.turnConfigured);
      }
    } catch {}
  }

  function initBroadcastDiscovery() {
    if (typeof BroadcastChannel !== "function" || state.lanChannel) return;
    try {
      const ch = new BroadcastChannel("opentransfer-lan");
      ch.onmessage = () => {
        if (state.ws && state.ws.readyState === WebSocket.OPEN) {
          try { state.ws.send(JSON.stringify({ type: "refresh" })); } catch {}
        }
      };
      ch.postMessage({ type: "hello", deviceId, at: Date.now() });
      state.lanChannel = ch;
    } catch {}
  }

  async function detectPublicIpv4(forceSend = false) {
    const seq = ++state.ipv4CheckSeq;
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), 2500);
    let found = null;
    try {
      const res = await fetch("https://api4.ipify.org?format=json", { signal: ctrl.signal, cache: "no-store" });
      if (res.ok) {
        const data = await res.json();
        if (data && typeof data.ip === "string" && /^\d{1,3}(\.\d{1,3}){3}$/.test(data.ip)) found = data.ip;
      }
    } catch { found = null; }
    finally { clearTimeout(timer); }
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
    const seenDev = new Set();
    const deduped = [];
    for (const p of filtered) {
      if (p.deviceId) {
        if (seenDev.has(p.deviceId)) continue;
        seenDev.add(p.deviceId);
      }
      deduped.push(p);
    }

    const nowMs = Date.now();
    const activeIds = new Set(deduped.map((p) => p.id));
    for (const pid of Array.from(state.sameLanByPeer.keys())) {
      if (!activeIds.has(pid)) {
        if (!isPeerInActiveTransfer(pid)) teardownPeer(pid, true);
        state.sameLanByPeer.delete(pid);
        state.peerLastHeard.delete(pid);
        state.peerStale.delete(pid);
      }
    }
    for (const p of deduped) {
      const serverAge = typeof p.lastSeenAgoMs === "number" ? p.lastSeenAgoMs : 0;
      state.peerLastHeard.set(p.id, nowMs - serverAge);
      if (serverAge > PEER_STALE_UI_MS) state.peerStale.add(p.id);
      else state.peerStale.delete(p.id);

      const prevLan = state.sameLanByPeer.get(p.id);
      if (prevLan !== undefined && prevLan !== Boolean(p.sameLan)) {
        if (!isPeerInActiveTransfer(p.id)) {
          teardownPeer(p.id, true);
        }
        if (!p.sameLan && p.viaRoom) toast(`${p.name} left Wi-Fi (paired via Room ${p.viaRoom})`, "info");
        else if (p.sameLan) toast(`${p.name} is on your Wi-Fi!`, "ok");
      }
      state.sameLanByPeer.set(p.id, Boolean(p.sameLan));
    }

    state.peers = deduped;
    renderStatusUI();
    renderPeersUI();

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

    for (const p of deduped) {
      if (state.autoTried.has(p.id) || state.connTypes.get(p.id) === "relay" || state.pcs.has(p.id)) continue;
      if (state.self && state.self.id > p.id) {
        state.autoTried.add(p.id);
        initiateDirectConnection(p.id);
      }
    }
  }

  function stopPingTimer() {
    if (state.pingTimer) { clearInterval(state.pingTimer); state.pingTimer = null; }
  }

  function connect(resetNetworkHint = false) {
    if (state.reconnectTimer) { clearTimeout(state.reconnectTimer); state.reconnectTimer = null; }
    stopPingTimer();
    if (state.ws) { try { state.ws.onclose = null; state.ws.onerror = null; state.ws.close(); } catch {} state.ws = null; }
    if (resetNetworkHint) { state.publicIpv4 = null; teardownAllPeers(); }

    let savedName = "";
    try { savedName = localStorage.getItem("ot_name") || ""; } catch {}
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    const params = new URLSearchParams({ deviceId, kind: deviceKind, os: osLabel });
    if (savedName) params.set("name", savedName);
    if (state.room) params.set("room", state.room);
    if (state.publicIpv4) params.set("ipv4", state.publicIpv4);

    const ws = new WebSocket(`${proto}//${location.host}/ws?${params.toString()}`);
    state.ws = ws;

    ws.onopen = () => {
      state.wsRetry = 0;
      state.lastPongAt = Date.now();
      renderStatusUI();
      // Run 3-layer parallel discovery: LAN probe + IPv4 dual-stack hint + STUN/TURN refresh
      probeLocalLanCandidates();
      detectPublicIpv4(true);
      refreshIceServers();
      initBroadcastDiscovery();
      stopPingTimer();
      const sendPing = () => {
        if (!state.ws || state.ws.readyState !== WebSocket.OPEN) return;
        if (Date.now() - state.lastPongAt > PONG_TIMEOUT_MS) { connect(true); return; }
        try {
          state.lastPingSentAt = performance.now();
          state.ws.send(JSON.stringify({ type: "ping" }));
        } catch { connect(true); }
      };
      sendPing();
      state.pingTimer = setInterval(sendPing, PING_INTERVAL_MS);
    };

    ws.onmessage = async (ev) => {
      let msg;
      try { msg = JSON.parse(ev.data); } catch { return; }
      state.lastPongAt = Date.now();

      if (msg.type === "pong" && state.lastPingSentAt > 0) {
        const rtt = Math.max(1, Math.round(performance.now() - state.lastPingSentAt));
        state.pingMs = rtt;
        netMetaPing.textContent = `Latency: ${rtt} ms`;
        settingsPingStat.textContent = `${rtt} ms`;
      }

      if (msg.type === "welcome") {
        state.self = msg.self;
        state.iceServers = msg.iceServers || state.iceServers;
        state.turnConfigured = Boolean(msg.turnConfigured);
        state.room = msg.room || state.room;
        syncSelfLabels();
        renderStatusUI();
      } else if (msg.type === "peers" || (msg.type === "pong" && Array.isArray(msg.peers))) {
        applyPeers(msg.peers);
      } else if (msg.type === "room-joined") {
        state.room = msg.room;
        renderStatusUI();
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
        renderStatusUI();
      } else if (msg.type === "signal") {
        if (msg.from) {
          state.peerLastHeard.set(msg.from, Date.now());
          state.peerStale.delete(msg.from);
        }
        await handleSignal(msg.from, msg.signal);
      } else if (msg.type === "reconnect-request") {
        if (msg.from && !isPeerInActiveTransfer(msg.from)) {
          state.peerStale.delete(msg.from);
          state.peerLastHeard.set(msg.from, Date.now());
          teardownPeer(msg.from, true);
          state.lastRadarSig = "";
          renderPeersUI();
          if (state.self && state.self.id > msg.from) {
            state.autoTried.add(msg.from);
            initiateDirectConnection(msg.from);
          }
        }
      } else if (msg.type === "relay") {
        if (msg.from) {
          state.peerLastHeard.set(msg.from, Date.now());
          state.peerStale.delete(msg.from);
        }
        handleIncomingRelay(msg.from, msg.fromPeer, msg.payload);
      }
    };

    ws.onclose = (ev) => {
      stopPingTimer();
      if (ev && ev.code === 4001) return;
      renderStatusUI();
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
      renderStatusUI();
      renderPeersUI();
      return;
    }
    connect(true);
  }

  function ensureFreshConnection() {
    if (!navigator.onLine) { handleNetworkSwitch(); return; }
    if (!state.ws || state.ws.readyState === WebSocket.CLOSED || state.ws.readyState === WebSocket.CLOSING) connect(true);
    else if (state.ws.readyState === WebSocket.OPEN) {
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
    try { sendRelayRaw(peerId, { type: "e2e-pub", pub: me.pubJwk, kid: me.kid, reply }); } catch {}
  }

  async function handleE2ePub(peerId, payload) {
    if (!HAS_E2E || !payload || !payload.pub) return;
    const pub = payload.pub;
    if (pub.kty !== "EC" || pub.crv !== "P-256" || typeof pub.x !== "string" || typeof pub.y !== "string") return;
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
    if (payload.reply !== false || !state.relayPubSent.has(peerId)) await sendRelayPub(peerId, false);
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
    if (!HAS_E2E) { sendRelayRaw(to, payload); return; }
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

  // ---------- Perfect Negotiation WebRTC ----------
  function getOrCreatePeer(peerId) {
    let pc = state.pcs.get(peerId);
    if (pc && pc.connectionState !== "closed" && pc.connectionState !== "failed") return pc;

    pc = new RTCPeerConnection({
      iceServers: state.iceServers,
      bundlePolicy: "max-bundle",
      iceCandidatePoolSize: 2,
    });
    state.pcs.set(peerId, pc);
    if (state.connTypes.get(peerId) !== "relay") state.connTypes.set(peerId, "connecting");
    renderPeersUI();

    pc.onicecandidate = (e) => { if (e.candidate) sendSig(peerId, { candidate: e.candidate }); };
    pc.onnegotiationneeded = async () => {
      try {
        state.makingOffer.set(peerId, true);
        await pc.setLocalDescription();
        sendSig(peerId, { sdp: pc.localDescription });
      } catch {}
      finally { state.makingOffer.set(peerId, false); }
    };
    pc.ondatachannel = (e) => setupDataChannel(peerId, e.channel);
    pc.onconnectionstatechange = async () => {
      if (pc.connectionState === "connected") {
        clearConnectTimer(peerId);
        const mode = await detectRouteType(pc, peerId);
        state.connTypes.set(peerId, mode);
        renderPeersUI();
      } else if (pc.connectionState === "failed" || pc.connectionState === "closed") {
        settlePeerOnRelay(peerId, true);
      }
    };

    clearConnectTimer(peerId);
    const peer = state.peers.find((x) => x.id === peerId);
    const timeoutMs = (peer && peer.sameLan) ? 5500 : (state.turnConfigured ? 7000 : 3500);
    state.connectTimers.set(peerId, setTimeout(() => {
      const dc = state.dcs.get(peerId);
      if (!dc || dc.readyState !== "open") settlePeerOnRelay(peerId, true);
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
    if (ip.endsWith(".local")) return true;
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
      let selectedPair = null;
      for (const report of stats.values()) {
        if (report.type === "transport" && report.selectedCandidatePairId) {
          selectedPair = stats.get(report.selectedCandidatePairId) || null;
          break;
        }
      }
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
          if ((local.candidateType === "host" && remote.candidateType === "host") || (isPrivateIp(local.address) && isPrivateIp(remote.address)) || sameLan) return "lan";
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
      renderPeersUI();
    };
    dc.onclose = () => {
      if (state.dcs.get(peerId) === dc) {
        state.dcs.delete(peerId);
        if (state.connTypes.get(peerId) !== "relay") state.connTypes.delete(peerId);
        renderPeersUI();
        // Post-transfer persistence: keep peer in room & gently auto-renegotiate a fresh DataChannel
        scheduleAutoRenegotiate(peerId, 1600);
      }
    };
    dc.onmessage = (ev) => {
      state.peerLastHeard.set(peerId, Date.now());
      state.peerStale.delete(peerId);
      if (typeof ev.data === "string") {
        handleIncomingMeta(peerId, null, JSON.parse(ev.data), state.connTypes.get(peerId) || "p2p");
      } else {
        for (const item of state.incomingFiles.values()) {
          if (item.fromId === peerId) { appendIncomingChunk(item, ev.data); break; }
        }
      }
    };
  }

  async function flushPendingIce(peerId, pc) {
    const q = state.pendingIce.get(peerId) || [];
    state.pendingIce.delete(peerId);
    for (const cand of q) { try { await pc.addIceCandidate(new RTCIceCandidate(cand)); } catch {} }
  }

  async function handleSignal(fromId, signal) {
    if (!signal) return;
    if (state.connTypes.get(fromId) === "relay" && !state.pcs.has(fromId)) return;
    state.autoTried.add(fromId);
    const pc = getOrCreatePeer(fromId);
    try {
      if (signal.sdp) {
        const desc = new RTCSessionDescription(signal.sdp);
        const offerCollision = desc.type === "offer" && (state.makingOffer.get(fromId) || pc.signalingState !== "stable");
        if (offerCollision && !isPolite(fromId)) return;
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
    } catch {}
  }

  async function getTransport(peerId) {
    const existing = state.dcs.get(peerId);
    if (existing && existing.readyState === "open") {
      const peer = state.peers.find((x) => x.id === peerId);
      return { kind: "webrtc", dc: existing, route: getPeerStatus(peer) };
    }
    if (state.allowRelay && state.connTypes.get(peerId) === "relay" && state.ws && state.ws.readyState === WebSocket.OPEN) {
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
      if (dc && dc.readyState === "open") return { kind: "webrtc", dc, route: getPeerStatus(peer) };
      await new Promise((r) => setTimeout(r, 100));
    }
    if (!state.allowRelay) throw new Error("Direct P2P failed and Remote Relay is OFF in Settings");
    if (state.ws && state.ws.readyState === WebSocket.OPEN) {
      settlePeerOnRelay(peerId, true);
      return { kind: "relay", route: "relay" };
    }
    throw new Error("Connection lost — please refresh and try again");
  }

  // ---------- Active Transfer Modal & Tray ----------
  function renderTransferTray(files, activeIndex, activePct) {
    xferTrayList.textContent = "";
    files.forEach((f, idx) => {
      const row = document.createElement("div");
      row.className = "tray-row";
      const top = document.createElement("div");
      top.className = "tray-row-top";
      const nm = document.createElement("span");
      nm.className = "tray-row-name";
      nm.textContent = idx === activeIndex ? `${f.actionLabel || "Sending"}: ${f.name}` : f.name;
      const sz = document.createElement("span");
      sz.className = "mono";
      sz.style.fontSize = "11px";
      sz.style.color = "var(--muted)";
      sz.textContent = formatBytes(f.size);
      top.appendChild(nm);
      top.appendChild(sz);
      row.appendChild(top);
      if (idx === activeIndex) {
        const bar = document.createElement("div");
        bar.className = "tray-row-bar";
        const fill = document.createElement("div");
        fill.className = "tray-row-fill";
        fill.style.width = `${activePct}%`;
        bar.appendChild(fill);
        row.appendChild(bar);
      }
      xferTrayList.appendChild(row);
    });
  }

  function updateTransferSheet(opts) {
    const {
      header = "Transferring…",
      pct = 0,
      sent = 0,
      total = 0,
      speed = 0,
      routeLabel = "Direct Local P2P",
      fromName = "You",
      toName = "Device",
      etaText = "",
      files = [],
      activeIndex = 0,
      activePct = pct,
      paused = false,
      allowPause = true,
    } = opts;

    xferHeaderText.textContent = state.room ? `Room: ${state.room} • ${header}` : header;
    xferRingFill.style.strokeDashoffset = String(RING_CIRCUMFERENCE * (1 - pct / 100));
    xferRingPct.textContent = `${pct}%`;
    xferCompleteHeading.textContent = paused ? "Transfer Paused" : `${pct}% Complete`;
    xferBytesSub.textContent = `${formatBytes(sent)} of ${formatBytes(total)}`;
    xferSpeedPill.textContent = `${formatBytes(speed)}/s • ${routeLabel}`;
    xferRouteText.textContent = `${fromName} → ${toName}`;
    xferWave.classList.toggle("paused", paused);
    xferEtaText.textContent = paused ? "Tap Resume to continue" : (etaText || "Transferring…");
    pauseXferBtn.classList.toggle("hidden", !allowPause);
    pauseXferBtn.textContent = paused ? "Resume" : "Pause";
    renderTransferTray(files, activeIndex, activePct);
    if (!state.xferMinimized) transferModal.classList.remove("hidden");
  }

  function wakePauseWaiters() {
    while (state.pauseWaiters.length) state.pauseWaiters.shift()();
  }

  function sendControlToPeer(peerId, transport, payload) {
    try {
      if (transport && transport.kind === "webrtc" && transport.dc && transport.dc.readyState === "open") {
        transport.dc.send(JSON.stringify(payload));
        return;
      }
    } catch {}
    const dc = state.dcs.get(peerId);
    if (dc && dc.readyState === "open") { try { dc.send(JSON.stringify(payload)); return; } catch {} }
    sendRelay(peerId, payload).catch(() => {});
  }

  function togglePauseOutgoing() {
    if (!state.activeOutgoing) return;
    state.transferPaused = !state.transferPaused;
    pauseXferBtn.textContent = state.transferPaused ? "Resume" : "Pause";
    xferWave.classList.toggle("paused", state.transferPaused);
    xferCompleteHeading.textContent = state.transferPaused ? "Transfer Paused" : `${xferRingPct.textContent} Complete`;
    if (!state.transferPaused) wakePauseWaiters();
  }

  function cancelActiveTransfer() {
    if (state.activeOutgoing) {
      const out = state.activeOutgoing;
      state.cancelBatch = true;
      state.transferPaused = false;
      state.cancelledOutgoing.add(out.id);
      wakePauseWaiters();
      sendControlToPeer(out.peerId, out.transport, {
        type: "file-cancel",
        id: out.id,
        name: out.name,
        by: "sender",
      });
      return;
    }
    const first = state.incomingFiles.values().next().value;
    if (first) {
      sendControlToPeer(first.fromId, null, {
        type: "file-cancel",
        id: first.meta.id,
        name: first.meta.name,
        by: "receiver",
      });
      showIncomingCancelled(first, "You cancelled");
      transferModal.classList.add("hidden");
    }
  }

  // ---------- Sending (Immediate on Pick + Send to All + Text Beam) ----------
  function getTargetPeerIds() {
    if (!state.peers.length) return [];
    if (state.sendToAll) return state.peers.map((p) => p.id);
    if (state.selectedPeerId && state.peers.some((p) => p.id === state.selectedPeerId)) return [state.selectedPeerId];
    return [state.peers[0].id];
  }

  async function sendText() {
    const targets = getTargetPeerIds();
    const text = msgInput.value;
    if (!targets.length) {
      toast("Connect another device first (or tap Invite)", "err");
      return;
    }
    if (!text.trim()) {
      toast("Paste or type some text first", "info");
      return;
    }
    sendTextBtn.disabled = true;
    try {
      const sentTo = [];
      let lastRoute = "p2p";
      for (const peerId of targets) {
        const t = await getTransport(peerId);
        if (t.kind === "webrtc") t.dc.send(JSON.stringify({ type: "text", text }));
        else await sendRelay(peerId, { type: "text", text });
        sentTo.push(peerName(peerId));
        lastRoute = t.route || lastRoute;
      }
      addReceived({
        direction: "out",
        kind: "text",
        toName: sentTo.join(", "),
        route: lastRoute,
        text,
        timeLabel: formatClock(),
      });
      msgInput.value = "";
      msgInput.style.height = "";
      toast(
        targets.length > 1 ? `Text beamed to ${targets.length} devices!` : `Text sent to ${peerName(targets[0])}!`,
        "ok"
      );
    } catch (e) {
      toast(e.message, "err");
    } finally {
      sendTextBtn.disabled = false;
    }
  }

  async function sendFiles(fileList) {
    const files = Array.from(fileList || []);
    if (!files.length) return;
    const targets = getTargetPeerIds();
    if (!targets.length) {
      toast("No device connected yet — tap Invite to pair!", "err");
      filePicker.value = "";
      return;
    }

    state.cancelBatch = false;
    state.transferPaused = false;
    state.xferMinimized = false;
    let wasCancelled = false;

    const totalAllBytes = files.reduce((a, f) => a + (f.size || 0), 0) * targets.length;
    let sentAll = 0;
    const startedAt = performance.now();

    try {
      for (let ti = 0; ti < targets.length; ti++) {
        if (state.cancelBatch) { wasCancelled = true; break; }
        const peerId = targets[ti];
        const t = await getTransport(peerId);
        if (t.kind === "webrtc") t.dc.bufferedAmountLowThreshold = 256 * 1024;
        const rInfo = routeDisplay(t.route);
        const trayFiles = files.map((f) => ({ name: f.name, size: f.size, actionLabel: "Sending" }));

        for (let fi = 0; fi < files.length; fi++) {
          if (state.cancelBatch) { wasCancelled = true; break; }
          const file = files[fi];
          const id = Math.random().toString(36).slice(2);
          state.activeOutgoing = { id, peerId, name: file.name, transport: t };

          const headerTxt = targets.length > 1
            ? `Sending to ${peerName(peerId)} (${ti + 1}/${targets.length})`
            : `Sending ${files.length} File${files.length === 1 ? "" : "s"}`;

          if (t.kind === "webrtc") {
            t.dc.send(JSON.stringify({ type: "file-start", id, name: file.name, size: file.size, mime: file.type }));
          } else {
            await sendRelay(peerId, { type: "file-start", id, name: file.name, size: file.size, mime: file.type });
          }

          let offset = 0;
          let lastRender = 0;
          while (offset < file.size) {
            while (state.transferPaused && !state.cancelBatch && !state.cancelledOutgoing.has(id)) {
              await new Promise((res) => state.pauseWaiters.push(res));
            }
            if (state.cancelledOutgoing.has(id) || state.cancelBatch) { wasCancelled = true; break; }
            const slice = await file.slice(offset, offset + CHUNK_SIZE).arrayBuffer();
            if (state.cancelledOutgoing.has(id) || state.cancelBatch) { wasCancelled = true; break; }

            if (t.kind === "webrtc") {
              if (t.dc.bufferedAmount > 1024 * 1024) {
                await new Promise((res) => { t.dc.onbufferedamountlow = () => { t.dc.onbufferedamountlow = null; res(); }; });
              }
              if (state.cancelledOutgoing.has(id) || state.cancelBatch) { wasCancelled = true; break; }
              t.dc.send(slice);
            } else {
              await sendRelayChunk(peerId, id, slice);
              if (state.ws && state.ws.bufferedAmount > 512 * 1024) await new Promise((r) => setTimeout(r, 35));
            }

            offset += slice.byteLength;
            sentAll += slice.byteLength;
            const now = performance.now();
            if (now - lastRender > 80 || offset >= file.size) {
              lastRender = now;
              const speed = sentAll / Math.max(0.08, (now - startedAt) / 1000);
              state.lastSpeedBps = speed;
              const pct = totalAllBytes > 0 ? Math.min(100, Math.round((sentAll / totalAllBytes) * 100)) : 100;
              const filePct = file.size > 0 ? Math.min(100, Math.round((offset / file.size) * 100)) : 100;
              const remain = totalAllBytes > sentAll && speed > 0 ? (totalAllBytes - sentAll) / speed : 0;
              updateTransferSheet({
                header: headerTxt,
                pct,
                sent: sentAll,
                total: totalAllBytes,
                speed,
                routeLabel: rInfo.label,
                fromName: state.self ? state.self.name : "You",
                toName: peerName(peerId),
                etaText: formatEta(remain),
                files: trayFiles,
                activeIndex: fi,
                activePct: filePct,
                paused: state.transferPaused,
                allowPause: true,
              });
              renderStatusUI();
            }
          }

          if (wasCancelled || state.cancelledOutgoing.has(id)) {
            addReceived({
              direction: "out",
              kind: "file",
              status: "cancelled",
              toName: peerName(peerId),
              route: t.route,
              fileName: file.name,
              fileSize: file.size,
              mime: file.type || "",
              timeLabel: formatClock(),
              url: (file.type && file.type.startsWith("image/")) ? URL.createObjectURL(file) : null,
            });
            toast("Transfer cancelled", "info");
            break;
          }

          if (t.kind === "webrtc") t.dc.send(JSON.stringify({ type: "file-end", id }));
          else await sendRelay(peerId, { type: "file-end", id });

          addReceived({
            direction: "out",
            kind: "file",
            status: "sent",
            toName: peerName(peerId),
            route: t.route,
            fileName: file.name,
            fileSize: file.size,
            mime: file.type || "",
            timeLabel: formatClock(),
            url: (file.type && file.type.startsWith("image/")) ? URL.createObjectURL(file) : null,
          });
        }
      }

      if (!wasCancelled) {
        toast(
          targets.length > 1
            ? `Sent ${files.length} file${files.length === 1 ? "" : "s"} to all ${targets.length} devices!`
            : `Sent ${files.length} file${files.length === 1 ? "" : "s"} to ${peerName(targets[0])}!`,
          "ok"
        );
      }
    } catch (e) {
      toast(e.message, "err");
    } finally {
      const prevPeer = state.activeOutgoing ? state.activeOutgoing.peerId : null;
      state.activeOutgoing = null;
      state.cancelBatch = false;
      state.transferPaused = false;
      wakePauseWaiters();
      filePicker.value = "";
      transferModal.classList.add("hidden");
      // Keep room & signaling alive; reopen DataChannel if it closed during/after transfer
      if (prevPeer) scheduleAutoRenegotiate(prevPeer, 1200);
      renderStatusUI();
      renderPeersUI();
    }
  }

  // ---------- Incoming Files + Complete Sheet + Inbox ----------
  function appendIncomingChunk(item, arrayBuf) {
    const byteLen = arrayBuf.byteLength;
    if (item.useOpfs) opfsStore.write(item.meta.id, arrayBuf);
    else item.chunks.push(arrayBuf);
    item.received += byteLen;
    item.lastChunkAt = performance.now();
    updateIncomingProgress(item, false);
  }

  function ensureIncomingBanner(item) {
    let ref = state.incomingEls.get(item.meta.id);
    if (ref) return ref;

    const root = document.createElement("div");
    root.className = "incoming-banner-card";
    const head = document.createElement("div");
    head.className = "ib-head";
    const fromTxt = document.createElement("span");
    fromTxt.textContent = `Receiving from ${item.fromName}`;
    const pct = document.createElement("span");
    pct.className = "mono";
    pct.textContent = "0%";
    head.appendChild(fromTxt);
    head.appendChild(pct);

    const fileEl = document.createElement("div");
    fileEl.className = "ib-file";
    fileEl.textContent = item.meta.name;

    const track = document.createElement("div");
    track.className = "ib-track";
    const fill = document.createElement("div");
    fill.className = "ib-fill";
    track.appendChild(fill);

    const meta = document.createElement("div");
    meta.className = "ib-meta";
    meta.textContent = `0 B / ${formatBytes(item.meta.size)}`;

    const actions = document.createElement("div");
    actions.style.display = "flex";
    actions.style.gap = "6px";
    const openBtn = document.createElement("button");
    openBtn.type = "button";
    openBtn.className = "mini-action";
    openBtn.textContent = "Details";
    openBtn.addEventListener("click", () => {
      state.xferMinimized = false;
      transferModal.classList.remove("hidden");
    });
    const cancelBtn = document.createElement("button");
    cancelBtn.type = "button";
    cancelBtn.className = "mini-action";
    cancelBtn.style.color = "var(--danger)";
    cancelBtn.textContent = "Cancel";
    cancelBtn.addEventListener("click", () => {
      const active = state.incomingFiles.get(item.meta.id);
      if (active) {
        sendControlToPeer(active.fromId, null, { type: "file-cancel", id: active.meta.id, name: active.meta.name, by: "receiver" });
        showIncomingCancelled(active, "You cancelled");
      } else removeIncomingItem(item.meta.id);
    });
    actions.appendChild(openBtn);
    actions.appendChild(cancelBtn);

    root.appendChild(head);
    root.appendChild(fileEl);
    root.appendChild(track);
    root.appendChild(meta);
    root.appendChild(actions);

    incomingOverlayList.prepend(root);
    incomingOverlay.classList.remove("hidden");
    ref = { root, fromTxt, pct, fill, meta, holdTimer: null };
    state.incomingEls.set(item.meta.id, ref);
    return ref;
  }

  function updateIncomingProgress(item, force = false) {
    const now = performance.now();
    const total = Math.max(0, Number(item.meta.size) || 0);
    const pctNum = total > 0 ? Math.min(100, Math.round((item.received / total) * 100)) : 0;
    if (!force && now - item.lastRenderAt < 80 && pctNum === item.lastPct) return;
    item.lastRenderAt = now;
    item.lastPct = pctNum;

    const elapsed = Math.max(0.05, (now - item.startedAt) / 1000);
    const speed = item.received / elapsed;
    state.lastSpeedBps = speed;
    const remain = total > item.received && speed > 0 ? (total - item.received) / speed : 0;
    const r = routeDisplay(item.route);

    const ref = ensureIncomingBanner(item);
    ref.pct.textContent = `${pctNum}%`;
    ref.fill.style.width = `${pctNum}%`;
    ref.meta.textContent = `${formatBytes(item.received)} / ${formatBytes(total)} • ${formatBytes(speed)}/s (${r.label})`;

    if (!state.activeOutgoing) {
      updateTransferSheet({
        header: `Receiving ${item.meta.name}`,
        pct: pctNum,
        sent: item.received,
        total,
        speed,
        routeLabel: r.label,
        fromName: item.fromName,
        toName: state.self ? state.self.name : "You",
        etaText: total > item.received ? formatEta(remain) : "Finishing…",
        files: Array.from(state.incomingFiles.values()).map((it) => ({
          name: it.meta.name,
          size: it.meta.size,
          actionLabel: "Receiving",
        })),
        activeIndex: 0,
        activePct: pctNum,
        paused: false,
        allowPause: false,
      });
    }
    renderStatusUI();
  }

  function showIncomingCancelled(item, reasonText) {
    if (item && item.useOpfs) { opfsStore.abort(item.meta.id, item.opfsName); item.useOpfs = false; }
    state.incomingFiles.delete(item.meta.id);
    const ref = ensureIncomingBanner(item);
    ref.fromTxt.textContent = "Transfer cancelled";
    ref.pct.textContent = "STOP";
    ref.meta.textContent = `${item.meta.name} • ${reasonText}`;
    if (ref.holdTimer) clearTimeout(ref.holdTimer);
    ref.holdTimer = setTimeout(() => removeIncomingItem(item.meta.id), 3000);
    if (!state.activeOutgoing && state.incomingFiles.size === 0) transferModal.classList.add("hidden");
  }

  function removeIncomingItem(id) {
    const active = state.incomingFiles.get(id);
    if (active && active.useOpfs) opfsStore.abort(id, active.opfsName);
    state.incomingFiles.delete(id);
    const ref = state.incomingEls.get(id);
    if (ref) {
      if (ref.holdTimer) clearTimeout(ref.holdTimer);
      ref.root.remove();
      state.incomingEls.delete(id);
    }
    incomingOverlay.classList.toggle("hidden", incomingOverlayList.children.length === 0);
  }

  setInterval(() => {
    const now = performance.now();
    for (const [id, item] of Array.from(state.incomingFiles.entries())) {
      if (now - item.lastChunkAt > INCOMING_STALE_MS) {
        removeIncomingItem(id);
        // Keep room, signaling socket, and peer intact after timeout; allow fresh renegotiation
        if (item.fromId) scheduleAutoRenegotiate(item.fromId, 1200);
        toast(`Transfer of ${item.meta.name} from ${item.fromName} timed out — peer stays in room`, "err");
      }
    }
    const wall = Date.now();
    let staleChanged = false;
    for (const p of state.peers) {
      const last = state.peerLastHeard.get(p.id) || wall;
      const shouldBeStale = (wall - last) > PEER_STALE_UI_MS;
      if (shouldBeStale && !state.peerStale.has(p.id)) {
        state.peerStale.add(p.id);
        staleChanged = true;
      } else if (!shouldBeStale && state.peerStale.has(p.id)) {
        state.peerStale.delete(p.id);
        staleChanged = true;
      }
    }
    if (staleChanged) renderPeersUI();
  }, 2000);

  function handleIncomingMeta(peerId, fromPeer, meta, route) {
    if (!meta || !meta.type) return;
    const senderName = (fromPeer && fromPeer.name) || peerName(peerId);

    if (meta.type === "route-hint") {
      if (meta.mode === "relay" && state.allowRelay) {
        const dc = state.dcs.get(peerId);
        if (!dc || dc.readyState !== "open") settlePeerOnRelay(peerId, false);
      }
      return;
    }

    if (meta.type === "file-cancel") {
      if (state.activeOutgoing && state.activeOutgoing.id === meta.id) {
        state.cancelledOutgoing.add(meta.id);
        state.cancelBatch = true;
        state.transferPaused = false;
        wakePauseWaiters();
        toast(`${senderName} cancelled the transfer`, "err");
      }
      const item = state.incomingFiles.get(meta.id);
      if (item) {
        const who = meta.by === "receiver" ? "Cancelled" : `Cancelled by ${senderName}`;
        showIncomingCancelled(item, who);
        if (meta.by !== "receiver") toast(`Transfer cancelled by ${senderName}`, "err");
      }
      return;
    }

    if (meta.type === "text") {
      addReceived({ kind: "text", fromName: senderName, route, text: meta.text });
      toast(`Text received from ${senderName}!`, "ok");
    } else if (meta.type === "file-start") {
      const now = performance.now();
      state.xferMinimized = false;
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
        if (opfsName) { item.useOpfs = true; item.opfsName = opfsName; }
      }
      state.incomingFiles.set(meta.id, item);
      ensureIncomingBanner(item);
      updateIncomingProgress(item, true);
    } else if (meta.type === "file-chunk") {
      const item = state.incomingFiles.get(meta.id);
      if (item && meta.data) appendIncomingChunk(item, base64ToUint8Array(meta.data).buffer);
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

  function triggerAutoDownload(dlUrl, fileName) {
    try {
      // Never auto-open/preview on iOS Safari — keep user in control via Save button / Files sheet
      if (IS_IOS) return false;
      const a = document.createElement("a");
      a.href = dlUrl;
      a.download = fileName || "download";
      a.rel = "noopener noreferrer";
      a.style.display = "none";
      document.body.appendChild(a);
      a.click();
      setTimeout(() => a.remove(), 120);
      return true;
    } catch { return false; }
  }

  async function finalizeIncomingFile(item, senderName, route) {
    let blob;
    let opfsName = null;
    if (item.useOpfs && item.opfsName) {
      const closed = await opfsStore.close(item.meta.id);
      if (!closed || !closed.ok) throw new Error("Could not finalize file on disk");
      blob = await opfsStore.getFileBlob(item.opfsName, item.meta.name, item.meta.mime);
      opfsName = item.opfsName;
    } else {
      blob = new Blob(item.chunks, { type: item.meta.mime || "application/octet-stream" });
      item.chunks = [];
    }
    // Thumbnail & Web Share API use original MIME; download anchor uses octet-stream to prevent inline preview hijacking
    const url = URL.createObjectURL(blob);
    const dlBlob = blob.slice(0, blob.size, "application/octet-stream");
    const dlUrl = URL.createObjectURL(dlBlob);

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
      } else if (!IS_IOS) {
        autoDownloaded = triggerAutoDownload(dlUrl, item.meta.name);
      }
    }

    const rec = {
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
      dlUrl,
    };
    addReceived(rec);
    removeIncomingItem(item.meta.id);

    state.recentBatchFiles.unshift(rec);
    if (state.batchCompleteTimer) clearTimeout(state.batchCompleteTimer);
    if (state.incomingFiles.size === 0 && !state.activeOutgoing) {
      transferModal.classList.add("hidden");
      showCompleteSheet();
    }
  }

  function showCompleteSheet() {
    const items = state.recentBatchFiles.slice(0, 12);
    if (!items.length) return;
    const total = items.reduce((a, x) => a + (x.fileSize || 0), 0);
    const anyFolder = items.some((x) => x.folderSaved);
    const anyAuto = items.some((x) => x.autoDownloaded);

    completeHeaderText.textContent = state.room ? `Room: ${state.room} • File Received` : "File Received";
    completeSummarySub.textContent = `${items.length} File${items.length === 1 ? "" : "s"} ${anyFolder || anyAuto ? "Auto-Saved" : "Received"} • ${formatBytes(total)} total`;
    completeFolderNote.textContent = anyFolder
      ? `📁 Saved to ${items[0].folderLabel || "OpenTransfer"}\\ folder`
      : anyAuto
        ? "📁 Download started — tap Save below if needed"
        : (IS_MOBILE ? "📁 Ready — tap Save to download (no auto-open)" : "📁 Ready to download below");

    completeItemsList.textContent = "";
    items.forEach((it) => {
      const row = document.createElement("div");
      row.className = "tray-row";
      row.style.flexDirection = "row";
      row.style.alignItems = "center";
      row.style.gap = "9px";

      if (it.mime && it.mime.startsWith("image/")) {
        const img = document.createElement("img");
        img.className = "recv-thumb";
        img.src = it.url;
        img.alt = it.fileName;
        row.appendChild(img);
      } else {
        const ic = document.createElement("div");
        ic.className = "recv-thumb";
        ic.textContent = fileIconEmoji(it.mime, it.fileName);
        row.appendChild(ic);
      }

      const info = document.createElement("div");
      info.className = "recv-info";
      const nm = document.createElement("div");
      nm.className = "recv-name";
      nm.textContent = `${it.fileName} (${formatBytes(it.fileSize)})`;
      const st = document.createElement("div");
      st.className = "recv-saved-pill";
      st.textContent = it.folderSaved || it.autoDownloaded ? "✓ Auto-Saved" : "Ready to Save";
      info.appendChild(nm);
      info.appendChild(st);
      row.appendChild(info);

      const dlBtn = document.createElement("a");
      dlBtn.className = "mini-action";
      dlBtn.href = it.dlUrl || it.url;
      dlBtn.download = it.fileName;
      dlBtn.rel = "noopener noreferrer";
      dlBtn.textContent = "Save";
      row.appendChild(dlBtn);

      completeItemsList.appendChild(row);
    });

    completeModal.classList.remove("hidden");
    state.recentBatchFiles = [];
  }

  function handleIncomingRelay(fromId, fromPeer, payload) {
    if (!payload) return;
    if (payload.type === "e2e-pub") { handleE2ePub(fromId, payload).catch(() => {}); return; }
    const prev = state.relayRecvQueue.get(fromId) || Promise.resolve();
    const next = prev.then(() => processIncomingRelay(fromId, fromPeer, payload)).catch(() => {});
    state.relayRecvQueue.set(fromId, next);
  }

  async function processIncomingRelay(fromId, fromPeer, payload) {
    const dc = state.dcs.get(fromId);
    if (!dc || dc.readyState !== "open") {
      state.connTypes.set(fromId, "relay");
      renderPeersUI();
    }
    if (payload.type === "e2e-enc" || payload.type === "e2e-chunk") {
      if (!HAS_E2E) return;
      const entry = state.relayKeys.get(fromId);
      if (!entry || (payload.kid && entry.peerKid && payload.kid !== entry.peerKid)) {
        await sendRelayPub(fromId, true);
        return;
      }
      try {
        const iv = base64ToUint8Array(payload.iv);
        const ct = base64ToUint8Array(payload.ct);
        const plainBuf = await crypto.subtle.decrypt({ name: "AES-GCM", iv }, entry.key, ct);
        if (payload.type === "e2e-enc") handleIncomingMeta(fromId, fromPeer, JSON.parse(new TextDecoder().decode(plainBuf)), "relay");
        else {
          const item = state.incomingFiles.get(payload.id);
          if (item) appendIncomingChunk(item, plainBuf);
        }
      } catch {
        clearRelayCrypto(fromId);
        await sendRelayPub(fromId, true);
      }
      return;
    }
    handleIncomingMeta(fromId, fromPeer, payload, "relay");
  }

  function formatClock() {
    try {
      return new Date().toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
    } catch { return ""; }
  }

  // ---------- Activity Feed (Sent & Received) Rendering ----------
  function addReceived(item) {
    if (!item.direction) item.direction = "in";
    if (!item.timeLabel) item.timeLabel = formatClock();
    state.received.unshift(item);
    recvCount.textContent = String(state.received.length);
    renderReceivedList();
  }

  function renderReceivedList() {
    recvList.textContent = "";
    if (!state.received.length) {
      const empty = document.createElement("div");
      empty.className = "recv-empty";
      empty.textContent = "Nothing sent or received yet. Files and texts you send or receive appear here.";
      recvList.appendChild(empty);
      return;
    }

    state.received.forEach((it) => {
      const isOut = it.direction === "out";
      const isCancelled = it.status === "cancelled";

      if (it.kind === "text") {
        const card = document.createElement("div");
        card.className = `recv-card text-card${isOut ? " sent-card" : ""}`;
        const head = document.createElement("div");
        head.className = "recv-text-head";
        const fromSpan = document.createElement("span");
        const dirTag = document.createElement("span");
        dirTag.className = `dir-pill${isOut ? " out" : ""}`;
        dirTag.textContent = isOut ? `↑ Sent to ${it.toName || "Peer"}` : `↓ From ${it.fromName}`;
        fromSpan.appendChild(dirTag);
        if (it.timeLabel) {
          const ts = document.createElement("span");
          ts.className = "mono";
          ts.style.marginLeft = "6px";
          ts.style.fontSize = "10.5px";
          ts.style.color = "var(--dim)";
          ts.textContent = it.timeLabel;
          fromSpan.appendChild(ts);
        }
        const copyBtn = document.createElement("button");
        copyBtn.type = "button";
        copyBtn.className = "mini-action";
        copyBtn.textContent = "Copy";
        copyBtn.addEventListener("click", async () => {
          try { await navigator.clipboard.writeText(it.text); toast("Copied to clipboard!", "ok"); }
          catch { toast("Select text to copy", "info"); }
        });
        head.appendChild(fromSpan);
        head.appendChild(copyBtn);
        const pre = document.createElement("pre");
        pre.className = "recv-text-body";
        pre.textContent = it.text;
        card.appendChild(head);
        card.appendChild(pre);
        recvList.appendChild(card);
        return;
      }

      const card = document.createElement("div");
      card.className = `recv-card${isOut ? " sent-card" : ""}${isCancelled ? " cancelled-card" : ""}`;
      if (it.url && it.mime && it.mime.startsWith("image/")) {
        const img = document.createElement("img");
        img.className = "recv-thumb";
        img.src = it.url;
        img.alt = it.fileName;
        card.appendChild(img);
      } else {
        const ic = document.createElement("div");
        ic.className = "recv-thumb";
        ic.textContent = fileIconEmoji(it.mime, it.fileName);
        card.appendChild(ic);
      }

      const info = document.createElement("div");
      info.className = "recv-info";
      const nm = document.createElement("div");
      nm.className = "recv-name";
      nm.textContent = it.fileName;
      nm.title = it.fileName;
      const meta = document.createElement("div");
      meta.className = "recv-meta";
      if (isOut) {
        const timePart = it.timeLabel ? ` • ${it.timeLabel}` : "";
        meta.textContent = `${formatBytes(it.fileSize)} • To ${it.toName || "Peer"}${timePart}`;
      } else {
        const saveTag = it.folderSaved ? ` • ${it.folderLabel}/` : it.autoDownloaded ? " • Auto-Saved" : "";
        const timePart = it.timeLabel ? ` • ${it.timeLabel}` : "";
        meta.textContent = `${formatBytes(it.fileSize)}${saveTag}${timePart}`;
      }
      info.appendChild(nm);
      info.appendChild(meta);

      const right = document.createElement("div");
      right.className = "recv-right-actions";
      if (isOut) {
        const badge = document.createElement("span");
        badge.className = `dir-pill${isCancelled ? " cancelled" : " out"}`;
        badge.textContent = isCancelled ? "Cancelled" : "↑ Sent";
        right.appendChild(badge);
      } else {
        const dl = document.createElement("a");
        dl.className = "mini-action";
        dl.href = it.dlUrl || it.url;
        dl.download = it.fileName;
        dl.rel = "noopener noreferrer";
        dl.textContent = (it.folderSaved || it.autoDownloaded) ? "Save" : "Download";
        right.appendChild(dl);

        if (typeof navigator.share === "function" && typeof navigator.canShare === "function") {
          const sh = document.createElement("button");
          sh.type = "button";
          sh.className = "mini-action";
          sh.textContent = "Files";
          sh.addEventListener("click", async () => {
            try {
              const b = await fetch(it.url).then((r) => r.blob());
              const f = new File([b], it.fileName, { type: it.mime || "application/octet-stream" });
              if (navigator.canShare({ files: [f] })) await navigator.share({ files: [f], title: it.fileName });
              else toast("Tap Save to download", "info");
            } catch (err) {
              if (!err || err.name !== "AbortError") toast("Could not open share sheet", "err");
            }
          });
          right.appendChild(sh);
        }
      }

      card.appendChild(info);
      card.appendChild(right);
      recvList.appendChild(card);
    });
  }

  function releaseReceivedResources() {
    for (const it of state.received) {
      if (it.url) { try { URL.revokeObjectURL(it.url); } catch {} }
      if (it.dlUrl) { try { URL.revokeObjectURL(it.dlUrl); } catch {} }
      if (it.opfsName) opfsStore.deleteFile(it.opfsName);
    }
    state.received = [];
    state.recentBatchFiles = [];
    recvCount.textContent = "0";
    renderReceivedList();
  }

  async function copyRoomOrSiteLink() {
    const url = state.room ? `${location.origin}/?room=${encodeURIComponent(state.room)}` : location.origin;
    try { await navigator.clipboard.writeText(url); toast("Link copied!", "ok"); }
    catch { toast(url, "info"); }
  }

  function promptRename() {
    const next = prompt("Name this device:", state.self ? state.self.name : "");
    if (next && next.trim()) {
      const clean = next.trim().slice(0, 32);
      try { localStorage.setItem("ot_name", clean); } catch {}
      if (state.self) state.self.name = clean;
      if (state.ws && state.ws.readyState === WebSocket.OPEN) {
        state.ws.send(JSON.stringify({ type: "rename", name: clean }));
      }
      syncSelfLabels();
    }
  }

  function openFolderOrGuide() {
    if (HAS_DIR_PICKER && state.saveDirHandle && state.saveDirPerm === "granted") {
      folderModal.classList.remove("hidden");
    } else {
      pickOrEnableOpenTransferFolder();
    }
  }

  function openRoomModal() {
    state.autoCloseOnRoomPeer = false;
    state.pendingJoinClose = false;
    renderStatusUI();
    roomModal.classList.remove("hidden");
  }

  // ---------- Event Wiring ----------
  brandBtn.addEventListener("click", () => window.scrollTo({ top: 0, behavior: "smooth" }));
  roomPillBtn.addEventListener("click", openRoomModal);
  inviteBtn.addEventListener("click", openRoomModal);
  settingsBtn.addEventListener("click", () => settingsModal.classList.remove("hidden"));
  themeToggleBtn.addEventListener("click", () => applyTheme(state.theme === "dark" ? "light" : "dark"));
  themeLightBtn.addEventListener("click", () => applyTheme("light"));
  themeDarkBtn.addEventListener("click", () => applyTheme("dark"));

  const doRescan = () => {
    teardownAllPeers();
    state.lastRadarSig = "";
    probeLocalLanCandidates();
    refreshIceServers();
    ensureFreshConnection();
    toast("Scanning network…", "info");
  };
  window.addEventListener("resize", () => {
    state.lastRadarSig = "";
    renderPeersUI();
  });
  rescanBtn.addEventListener("click", doRescan);
  mobileRescanBtn.addEventListener("click", doRescan);
  selfNodeBtn.addEventListener("click", promptRename);
  renameBtn.addEventListener("click", promptRename);

  // Dropzone & Immediate Send
  dropzone.addEventListener("click", () => filePicker.click());
  dropzone.addEventListener("keydown", (e) => {
    if (e.key === "Enter" || e.key === " ") { e.preventDefault(); filePicker.click(); }
  });
  ["dragenter", "dragover"].forEach((ev) => {
    dropzone.addEventListener(ev, (e) => { e.preventDefault(); dropzone.classList.add("dragover"); });
  });
  ["dragleave", "drop"].forEach((ev) => {
    dropzone.addEventListener(ev, (e) => { e.preventDefault(); dropzone.classList.remove("dragover"); });
  });
  dropzone.addEventListener("drop", (e) => sendFiles(e.dataTransfer && e.dataTransfer.files));
  filePicker.addEventListener("change", () => sendFiles(filePicker.files));

  // Inline Text Beam
  msgInput.addEventListener("input", () => {
    msgInput.style.height = "auto";
    const nextH = Math.min(92, msgInput.scrollHeight);
    msgInput.style.height = `${nextH}px`;
    msgInput.style.overflowY = msgInput.scrollHeight > 92 ? "auto" : "hidden";
  });
  msgInput.addEventListener("keydown", (e) => {
    if (e.key === "Enter" && !e.shiftKey) {
      e.preventDefault();
      sendText();
    }
  });
  textBeamForm.addEventListener("submit", (e) => { e.preventDefault(); sendText(); });
  pasteTextBtn.addEventListener("click", async () => {
    try {
      const txt = await navigator.clipboard.readText();
      if (txt) {
        msgInput.value = txt;
        msgInput.dispatchEvent(new Event("input"));
        msgInput.focus();
        toast("Pasted — tap Send!", "ok");
      } else toast("Clipboard is empty", "info");
    } catch {
      msgInput.focus();
      toast("Tap inside the box to paste manually", "info");
    }
  });

  // Auto-save & Relay toggles
  autoSaveSwitch.addEventListener("click", toggleAutoSave);
  completeAutoSaveSwitch.addEventListener("click", toggleAutoSave);
  settingsAutoSaveSwitch.addEventListener("click", toggleAutoSave);
  settingsRelaySwitch.addEventListener("click", toggleAllowRelay);

  // Inbox & Complete actions
  openFolderBtn.addEventListener("click", openFolderOrGuide);
  settingsFolderBtn.addEventListener("click", openFolderOrGuide);
  completeOpenFolderBtn.addEventListener("click", () => {
    completeModal.classList.add("hidden");
    openFolderOrGuide();
  });
  completeSendMoreBtn.addEventListener("click", () => {
    completeModal.classList.add("hidden");
    filePicker.click();
  });
  clearRecvBtn.addEventListener("click", releaseReceivedResources);
  mobileCopyLinkBtn.addEventListener("click", copyRoomOrSiteLink);
  copyRoomLinkBtn.addEventListener("click", copyRoomOrSiteLink);

  // Transfer modal controls
  minimizeXferBtn.addEventListener("click", () => { state.xferMinimized = true; transferModal.classList.add("hidden"); });
  transferBackdrop.addEventListener("click", () => { state.xferMinimized = true; transferModal.classList.add("hidden"); });
  pauseXferBtn.addEventListener("click", togglePauseOutgoing);
  cancelXferBtn.addEventListener("click", cancelActiveTransfer);

  // Room modal actions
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

  // Folder guide actions
  chooseFolderModalBtn.addEventListener("click", pickOrEnableOpenTransferFolder);
  forgetFolderBtn.addEventListener("click", async () => {
    state.saveDirHandle = null;
    state.saveDirPerm = "none";
    await idbClearDirHandle();
    updateFolderUI();
    folderModal.classList.add("hidden");
    toast("Reset to browser default Downloads folder", "info");
  });

  // Generic modal close
  document.querySelectorAll("[data-close]").forEach((el) => {
    el.addEventListener("click", () => $(el.dataset.close).classList.add("hidden"));
  });

  // Lifecycle
  document.addEventListener("visibilitychange", () => {
    if (document.visibilityState === "visible") ensureFreshConnection();
  });
  window.addEventListener("pageshow", ensureFreshConnection);
  window.addEventListener("online", handleNetworkSwitch);
  window.addEventListener("offline", handleNetworkSwitch);
  if (navigator.connection && typeof navigator.connection.addEventListener === "function") {
    navigator.connection.addEventListener("change", handleNetworkSwitch);
  }
  window.addEventListener("beforeunload", () => {
    for (const [id, item] of state.incomingFiles.entries()) {
      if (item.useOpfs) opfsStore.abort(id, item.opfsName);
    }
    releaseReceivedResources();
  });

  // ---------- Init ----------
  applyTheme(state.theme);
  selfAvatar.appendChild(deviceSvg(deviceKind));
  updateToggleUI();
  renderStatusUI();
  renderPeersUI();
  restoreSavedFolderHandle();
  syncSelfLabels();
  connect(false);
})();
