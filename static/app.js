(() => {
  "use strict";

  const CHUNK_SIZE = 48 * 1024;
  const LAN_CONNECT_TIMEOUT_MS = 3500;
  const REMOTE_CONNECT_TIMEOUT_MS = 2200;
  const PING_INTERVAL_MS = 2500;
  const PONG_TIMEOUT_MS = 5000;
  const INCOMING_STALE_MS = 18000;
  const DONE_BANNER_HOLD_MS = 2800;
  const RING_CIRCUMFERENCE = 2 * Math.PI * 72; // 452.389...
  const HAS_E2E = Boolean(window.crypto && crypto.subtle);
  const OPFS_DIR = "opentransfer-tmp";
  const HAS_DIR_PICKER = typeof window.showDirectoryPicker === "function";
  const IDB_NAME = "opentransfer-prefs";
  const IDB_STORE = "handles";
  const IDB_DIR_KEY = "saveDir";

  const CAT_ACCEPT = {
    photos: "image/*",
    videos: "video/*",
    docs: ".pdf,.doc,.docx,.xls,.xlsx,.ppt,.pptx,.txt,.md,.csv,.json,.zip,.rar,.7z",
    audio: "audio/*",
  };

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
          for (const name of stale) {
            try { await dir.removeEntry(name); } catch {}
          }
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

  // ---------- Device Identity ----------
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

  // ---------- App State ----------
  const state = {
    activeView: "discovery",
    activeCat: "photos",
    ws: null,
    wsRetry: 0,
    reconnectTimer: null,
    pingTimer: null,
    lastPingSentAt: 0,
    lastPongAt: 0,
    pingMs: null,
    self: null,
    peers: [],
    publicIpv4: null,
    ipv4CheckSeq: 0,
    iceServers: [{ urls: ["stun:stun.l.google.com:19302"] }],
    turnConfigured: false,
    room: new URLSearchParams(location.search).get("room") || null,
    selectedPeerId: null,
    pcs: new Map(),
    dcs: new Map(),
    makingOffer: new Map(),
    pendingIce: new Map(),
    connTypes: new Map(),
    autoTried: new Set(),
    connectTimers: new Map(),
    lastRadarSig: "",
    sameLanByPeer: new Map(),
    stagedFiles: [],          // [{ uid, file, thumbUrl }]
    incomingFiles: new Map(),
    incomingEls: new Map(),
    cancelledOutgoing: new Set(),
    activeOutgoing: null,     // { id, peerId, name, transport, peakSpeed }
    cancelBatch: false,
    transferPaused: false,
    pauseWaiters: [],
    lastCompleteBatch: null,  // { count, totalBytes, folderLabel, folderSaved, autoDownloaded }
    relayKeys: new Map(),
    relayKeyWaiters: new Map(),
    relayPubSent: new Set(),
    relayRecvQueue: new Map(),
    autoDownload: (() => {
      try {
        const v = localStorage.getItem("ot_auto_download");
        return v === null ? true : v === "1";
      } catch {
        return true;
      }
    })(),
    allowRelay: (() => {
      try {
        const v = localStorage.getItem("ot_allow_relay");
        return v === null ? true : v === "1";
      } catch {
        return true;
      }
    })(),
    saveDirHandle: null,
    saveDirPerm: "none",
    pendingJoinClose: false,
    autoCloseOnRoomPeer: false,
    received: [],
    hasUnseenFeed: false,
  };

  // ---------- DOM Refs ----------
  const $ = (id) => document.getElementById(id);

  // Header
  const brandHomeBtn = $("brandHomeBtn");
  const sigDot = $("sigDot");
  const selfNameChip = $("selfNameChip");
  const renameBtn = $("renameBtn");
  const rescanBtn = $("rescanBtn");

  // Views & Nav
  const VIEWS = {
    discovery: $("viewDiscovery"),
    files: $("viewFiles"),
    transfer: $("viewTransfer"),
    feed: $("viewFeed"),
    room: $("viewRoom"),
    settings: $("viewSettings"),
  };
  const navItems = Array.from(document.querySelectorAll(".nav-item"));
  const navFilesDot = $("navFilesDot");
  const roomNavLabel = $("roomNavLabel");

  // Screen 01: Discovery
  const topRoomCard = $("topRoomCard");
  const discRoomTitle = $("discRoomTitle");
  const discRoomSub = $("discRoomSub");
  const sigStatusPill = $("sigStatusPill");
  const radarRays = $("radarRays");
  const selfAvatar = $("selfAvatar");
  const selfNameLabel = $("selfNameLabel");
  const peersLayer = $("peersLayer");
  const radarStatusText = $("radarStatusText");
  const discAutoSaveCard = $("discAutoSaveCard");
  const discAutoSaveTitle = $("discAutoSaveTitle");
  const discAutoSaveSub = $("discAutoSaveSub");
  const discLanCard = $("discLanCard");
  const discLanTitle = $("discLanTitle");
  const discLanSub = $("discLanSub");
  const emptyHint = $("emptyHint");

  // Screen 02: Staging
  const filesRoomTitle = $("filesRoomTitle");
  const filesRoutePill = $("filesRoutePill");
  const peerSelect = $("peerSelect");
  const viewFeedQuickBtn = $("viewFeedQuickBtn");
  const feedBadgeInline = $("feedBadgeInline");
  const catChips = Array.from(document.querySelectorAll(".cat-chip"));
  const filesDropPane = $("filesDropPane");
  const dropzone = $("dropzone");
  const filePicker = $("filePicker");
  const stagedList = $("stagedList");
  const stagedSummary = $("stagedSummary");
  const clearStagedBtn = $("clearStagedBtn");
  const clipboardPane = $("clipboardPane");
  const msgInput = $("msgInput");
  const pasteTextBtn = $("pasteTextBtn");
  const clearTextBtn = $("clearTextBtn");
  const filesAutoSaveCard = $("filesAutoSaveCard");
  const filesAutoSaveIcon = $("filesAutoSaveIcon");
  const filesAutoSaveTitle = $("filesAutoSaveTitle");
  const filesTargetCard = $("filesTargetCard");
  const filesTargetIcon = $("filesTargetIcon");
  const filesTargetName = $("filesTargetName");
  const sendCtaBtn = $("sendCtaBtn");
  const sendCtaLabel = $("sendCtaLabel");

  // Screen 03: Active Transfer
  const xferRoomTitle = $("xferRoomTitle");
  const xferDirectionSub = $("xferDirectionSub");
  const xferLivePill = $("xferLivePill");
  const xferRingFill = $("xferRingFill");
  const xferPct = $("xferPct");
  const xferStateLabel = $("xferStateLabel");
  const xferBytesLabel = $("xferBytesLabel");
  const beamFromIcon = $("beamFromIcon");
  const beamFromName = $("beamFromName");
  const beamToIcon = $("beamToIcon");
  const beamToName = $("beamToName");
  const beamStream = document.querySelector(".beam-stream");
  const xferSpeedBadge = $("xferSpeedBadge");
  const xferEtaLabel = $("xferEtaLabel");
  const xferPeakText = $("xferPeakText");
  const xferFileName = $("xferFileName");
  const xferMiniFill = $("xferMiniFill");
  const pauseTransferBtn = $("pauseTransferBtn");
  const cancelTransferBtn = $("cancelTransferBtn");

  // Screen 04: Complete & Feed
  const feedRoomTitle = $("feedRoomTitle");
  const feedStatusPill = $("feedStatusPill");
  const feedSavedPill = $("feedSavedPill");
  const completeHero = $("completeHero");
  const completeSub = $("completeSub");
  const completeFolderPill = $("completeFolderPill");
  const recvCount = $("recvCount");
  const clearRecvBtn = $("clearRecvBtn");
  const recvList = $("recvList");
  const feedViewFolderBtn = $("feedViewFolderBtn");
  const feedFolderLabel = $("feedFolderLabel");
  const feedShareLinkBtn = $("feedShareLinkBtn");
  const feedAutoSaveBtn = $("feedAutoSaveBtn");
  const feedAutoSaveIcon = $("feedAutoSaveIcon");
  const feedAutoSaveLabel = $("feedAutoSaveLabel");
  const feedDoneBtn = $("feedDoneBtn");

  // Screen 05: Room Hub
  const hubRoomTitle = $("hubRoomTitle");
  const hubActivePill = $("hubActivePill");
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
  const hubDevicesTray = $("hubDevicesTray");
  const inviteShareBtn = $("inviteShareBtn");

  // Settings
  const settingsAvatar = $("settingsAvatar");
  const settingsName = $("settingsName");
  const settingsMeta = $("settingsMeta");
  const settingsRenameBtn = $("settingsRenameBtn");
  const settingsAutoSaveSwitch = $("settingsAutoSaveSwitch");
  const settingsAutoSaveDesc = $("settingsAutoSaveDesc");
  const settingsRelaySwitch = $("settingsRelaySwitch");
  const settingsRelayDesc = $("settingsRelayDesc");
  const pingLatencyStat = $("pingLatencyStat");
  const settingsFolderBtn = $("settingsFolderBtn");
  const settingsFolderSub = $("settingsFolderSub");
  const saveFolderBtnLabel = $("saveFolderBtnLabel");

  // Modal & Overlays
  const folderModal = $("folderModal");
  const chooseFolderModalBtn = $("chooseFolderModalBtn");
  const forgetFolderBtn = $("forgetFolderBtn");
  const incomingOverlay = $("incomingOverlay");
  const incomingOverlayList = $("incomingOverlayList");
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

  function peerKind(id) {
    const p = state.peers.find((x) => x.id === id);
    return p ? p.deviceKind : "desktop";
  }

  function deviceSvg(kind) {
    const NS = "http://www.w3.org/2000/svg";
    const svg = document.createElementNS(NS, "svg");
    svg.setAttribute("viewBox", "0 0 24 24");
    svg.setAttribute("fill", "none");
    svg.setAttribute("stroke", "currentColor");
    svg.setAttribute("stroke-width", "2.2");
    svg.setAttribute("stroke-linecap", "round");
    svg.setAttribute("stroke-linejoin", "round");
    if (kind === "mobile" || kind === "tablet") {
      const r = document.createElementNS(NS, "rect");
      r.setAttribute("x", "6"); r.setAttribute("y", "2");
      r.setAttribute("width", "12"); r.setAttribute("height", "20"); r.setAttribute("rx", "2.5");
      const d = document.createElementNS(NS, "line");
      d.setAttribute("x1", "11"); d.setAttribute("y1", "18"); d.setAttribute("x2", "13"); d.setAttribute("y2", "18");
      svg.appendChild(r); svg.appendChild(d);
    } else {
      const r = document.createElementNS(NS, "rect");
      r.setAttribute("x", "2"); r.setAttribute("y", "3");
      r.setAttribute("width", "20"); r.setAttribute("height", "14"); r.setAttribute("rx", "2");
      const l = document.createElementNS(NS, "line");
      l.setAttribute("x1", "8"); l.setAttribute("y1", "21"); l.setAttribute("x2", "16"); l.setAttribute("y2", "21");
      const s = document.createElementNS(NS, "line");
      s.setAttribute("x1", "12"); s.setAttribute("y1", "17"); s.setAttribute("x2", "12"); s.setAttribute("y2", "21");
      svg.appendChild(r); svg.appendChild(l); svg.appendChild(s);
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
    if (n.endsWith(".pdf")) return "📕";
    return "📄";
  }

  function routeDisplay(status) {
    switch (status) {
      case "lan": return { cls: "lan", label: "DIRECT LAN" };
      case "p2p": return { cls: "p2p", label: "DIRECT P2P" };
      case "relay": return { cls: "relay", label: HAS_E2E ? "E2E RELAYED" : "RELAYED" };
      case "connecting": return { cls: "connecting", label: "CONNECTING…" };
      case "wifi": return { cls: "lan", label: "SAME WI-FI" };
      case "remote":
      default: return { cls: "p2p", label: "REMOTE" };
    }
  }

  function getPeerStatus(peer) {
    if (!peer) return "remote";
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

  // ---------- View Navigation ----------
  function showView(name) {
    if (!VIEWS[name]) name = "discovery";
    state.activeView = name;
    for (const [k, el] of Object.entries(VIEWS)) {
      el.classList.toggle("active", k === name);
    }
    const navMap = {
      discovery: "discovery",
      files: "files",
      transfer: "files",
      feed: "files",
      room: "room",
      settings: "settings",
    };
    const activeTab = navMap[name] || "discovery";
    navItems.forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.tab === activeTab);
    });
    if (name === "feed") {
      state.hasUnseenFeed = false;
      updateFeedBadges();
    }
    if (name === "room") {
      renderRoomUI();
      renderHubDevicesTray();
    }
    if (name === "files") {
      renderTargetSelect();
    }
    window.scrollTo({ top: 0, behavior: "instant" });
  }

  function updateFeedBadges() {
    const count = state.received.length;
    feedBadgeInline.textContent = String(count);
    feedBadgeInline.classList.toggle("hidden", count === 0);
    navFilesDot.classList.toggle("hidden", !state.hasUnseenFeed && count === 0);
  }

  // ---------- Room & Status UI ----------
  function renderRoomUI() {
    const code = state.room;
    const hasPeers = state.peers.length > 0;
    const roomTitle = code ? `Room: ${code}` : "Same Wi-Fi";
    discRoomTitle.textContent = roomTitle;
    filesRoomTitle.textContent = roomTitle;
    xferRoomTitle.textContent = roomTitle;
    hubRoomTitle.textContent = code ? `Room: ${code}` : "Pair Across Networks";
    roomNavLabel.textContent = code ? `Room #${code}` : "Room";

    if (code) {
      const anyLan = state.peers.some((p) => p.sameLan);
      const anyRemote = state.peers.some((p) => !p.sameLan);
      discRoomSub.textContent = anyLan && anyRemote
        ? "Wi-Fi + 4G/5G cross-network"
        : anyRemote
          ? "Cross-network room active"
          : "Tap to view QR or invite link";
      radarStatusText.textContent = hasPeers
        ? `${state.peers.length} device${state.peers.length === 1 ? "" : "s"} in Room ${code} • Tap to send`
        : `Scanning for devices in Room ${code}…`;
      hubActivePill.textContent = hasPeers ? "Multi-Device Active" : "Waiting for Peer";
      joinRoomPane.classList.add("hidden");
      activeRoomPane.classList.remove("hidden");
      const shareUrl = `${location.origin}/?room=${encodeURIComponent(code)}`;
      roomCodeBig.textContent = `#${code}`;
      roomShareUrl.textContent = shareUrl;
      const expectedSrc = `/api/qr?url=${encodeURIComponent(shareUrl)}`;
      if (!roomQrImg.getAttribute("src") || !roomQrImg.getAttribute("src").includes(encodeURIComponent(shareUrl))) {
        roomQrImg.src = expectedSrc;
      }
    } else {
      discRoomSub.textContent = "Tap to pair across different networks";
      radarStatusText.textContent = hasPeers
        ? `${state.peers.length} device${state.peers.length === 1 ? "" : "s"} nearby • Tap to send`
        : "Scanning for devices on your Wi-Fi…";
      hubActivePill.textContent = "Same Wi-Fi Only";
      activeRoomPane.classList.add("hidden");
      joinRoomPane.classList.remove("hidden");
    }

    const allLan = hasPeers && state.peers.every((p) => p.sameLan);
    discLanTitle.textContent = allLan || !hasPeers ? "Same Wi-Fi / LAN" : "P2P + Room Paired";
    discLanSub.textContent = state.allowRelay ? "Fastest Local P2P" : "Direct P2P Only";
  }

  function renderHubDevicesTray() {
    hubDevicesTray.textContent = "";
    const meCard = document.createElement("div");
    meCard.className = "tray-card";
    const meIcon = document.createElement("div");
    meIcon.className = "tray-icon";
    meIcon.appendChild(deviceSvg(deviceKind));
    const meText = document.createElement("div");
    meText.className = "tray-text";
    const meName = document.createElement("div");
    meName.className = "tray-name";
    meName.textContent = `${state.self ? state.self.name : "You"} (You)`;
    const meStatus = document.createElement("div");
    meStatus.className = "tray-status";
    meStatus.textContent = state.room ? "Host • Ready" : "Ready";
    meText.appendChild(meName);
    meText.appendChild(meStatus);
    meCard.appendChild(meIcon);
    meCard.appendChild(meText);
    hubDevicesTray.appendChild(meCard);

    state.peers.forEach((p) => {
      const card = document.createElement("button");
      card.type = "button";
      card.className = "tray-card";
      card.style.cursor = "pointer";
      card.style.textAlign = "left";
      const icon = document.createElement("div");
      icon.className = "tray-icon";
      icon.appendChild(deviceSvg(p.deviceKind));
      const text = document.createElement("div");
      text.className = "tray-text";
      const name = document.createElement("div");
      name.className = "tray-name";
      name.textContent = p.name;
      const st = document.createElement("div");
      st.className = "tray-status";
      st.textContent = routeDisplay(getPeerStatus(p)).label;
      text.appendChild(name);
      text.appendChild(st);
      card.appendChild(icon);
      card.appendChild(text);
      card.addEventListener("click", () => {
        state.selectedPeerId = p.id;
        renderTargetSelect();
        showView("files");
      });
      hubDevicesTray.appendChild(card);
    });
  }

  // ---------- Radar Rendering (Screen 01) ----------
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
    radarRays.textContent = "";
    emptyHint.classList.toggle("hidden", state.peers.length > 0);

    const slots = [
      { x: 24, y: 28 }, { x: 76, y: 28 }, { x: 22, y: 71 }, { x: 78, y: 71 },
      { x: 50, y: 15 }, { x: 14, y: 50 }, { x: 86, y: 50 }, { x: 50, y: 80 },
    ];
    const NS = "http://www.w3.org/2000/svg";

    state.peers.slice(0, slots.length).forEach((p, idx) => {
      const pos = slots[idx];
      const status = getPeerStatus(p);
      const d = routeDisplay(status);

      // Glowing ray from center (50, 50) to peer node
      const line = document.createElementNS(NS, "line");
      line.setAttribute("x1", "50");
      line.setAttribute("y1", "50");
      line.setAttribute("x2", String(pos.x));
      line.setAttribute("y2", String(pos.y));
      line.setAttribute(
        "stroke",
        d.cls === "lan" ? "#86efac" : d.cls === "relay" ? "#ddd6fe" : "#fde047"
      );
      line.setAttribute("stroke-width", state.selectedPeerId === p.id ? "1.2" : "0.7");
      line.setAttribute("stroke-opacity", state.selectedPeerId === p.id ? "0.95" : "0.65");
      if (d.cls === "connecting") line.setAttribute("stroke-dasharray", "2 2");
      radarRays.appendChild(line);

      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = `peer-node${state.selectedPeerId === p.id ? " selected" : ""}`;
      btn.style.left = `${pos.x}%`;
      btn.style.top = `${pos.y}%`;

      const av = document.createElement("div");
      av.className = `sticker-icon ${d.cls}`;
      av.appendChild(deviceSvg(p.deviceKind));

      const lbl = document.createElement("div");
      lbl.className = "sticker-pill";
      lbl.textContent = p.name;

      const tag = document.createElement("div");
      tag.className = `peer-route-tag ${d.cls}`;
      tag.textContent = d.label;

      btn.appendChild(av);
      btn.appendChild(lbl);
      btn.appendChild(tag);

      btn.addEventListener("click", () => {
        state.selectedPeerId = p.id;
        if (state.connTypes.get(p.id) !== "relay" && !state.autoTried.has(p.id) && !state.pcs.has(p.id)) {
          state.autoTried.add(p.id);
          initiateDirectConnection(p.id);
        }
        renderRadar();
        renderTargetSelect();
        showView("files");
      });
      peersLayer.appendChild(btn);
    });

    renderHubDevicesTray();
  }

  // ---------- Staging Hub (Screen 02) ----------
  function renderTargetSelect() {
    peerSelect.textContent = "";
    if (!state.peers.length) {
      const opt = document.createElement("option");
      opt.value = "";
      opt.textContent = "No device yet";
      peerSelect.appendChild(opt);
      peerSelect.disabled = true;
      filesTargetName.textContent = "None";
      filesTargetIcon.textContent = "";
      filesTargetIcon.appendChild(deviceSvg("desktop"));
      filesRoutePill.textContent = "Waiting for Peer";
      sendCtaBtn.disabled = true;
      return;
    }

    if (!state.selectedPeerId || !state.peers.some((p) => p.id === state.selectedPeerId)) {
      state.selectedPeerId = state.peers[0].id;
    }

    peerSelect.disabled = false;
    state.peers.forEach((p) => {
      const opt = document.createElement("option");
      opt.value = p.id;
      opt.textContent = p.name;
      if (p.id === state.selectedPeerId) opt.selected = true;
      peerSelect.appendChild(opt);
    });

    const target = state.peers.find((p) => p.id === state.selectedPeerId);
    filesTargetName.textContent = target ? target.name : "None";
    filesTargetIcon.textContent = "";
    filesTargetIcon.appendChild(deviceSvg(target ? target.deviceKind : "desktop"));
    const r = routeDisplay(getPeerStatus(target));
    filesRoutePill.textContent = !target.sameLan && target.viaRoom
      ? `${r.label} • #${target.viaRoom}`
      : r.label;
    sendCtaBtn.disabled = false;
  }

  function addStagedFiles(fileList) {
    const incoming = Array.from(fileList || []);
    if (!incoming.length) return;
    for (const file of incoming) {
      const uid = `${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 8)}`;
      const thumbUrl = file.type && file.type.startsWith("image/") ? URL.createObjectURL(file) : null;
      state.stagedFiles.push({ uid, file, thumbUrl });
    }
    renderStagedFiles();
  }

  function removeStagedFile(uid) {
    const idx = state.stagedFiles.findIndex((s) => s.uid === uid);
    if (idx < 0) return;
    const item = state.stagedFiles.splice(idx, 1)[0];
    if (item.thumbUrl) {
      try { URL.revokeObjectURL(item.thumbUrl); } catch {}
    }
    renderStagedFiles();
  }

  function clearStagedFiles() {
    for (const s of state.stagedFiles) {
      if (s.thumbUrl) {
        try { URL.revokeObjectURL(s.thumbUrl); } catch {}
      }
    }
    state.stagedFiles = [];
    filePicker.value = "";
    renderStagedFiles();
  }

  function renderStagedFiles() {
    stagedList.textContent = "";
    const count = state.stagedFiles.length;
    stagedList.classList.toggle("hidden", count === 0);
    clearStagedBtn.classList.toggle("hidden", count === 0);

    let total = 0;
    state.stagedFiles.forEach((s) => {
      total += s.file.size || 0;
      const row = document.createElement("div");
      row.className = "staged-item";
      row.addEventListener("click", (e) => e.stopPropagation());

      if (s.thumbUrl) {
        const img = document.createElement("img");
        img.className = "staged-thumb";
        img.src = s.thumbUrl;
        img.alt = s.file.name;
        row.appendChild(img);
      } else {
        const ic = document.createElement("div");
        ic.className = "staged-thumb";
        ic.textContent = fileIconEmoji(s.file.type, s.file.name);
        row.appendChild(ic);
      }

      const meta = document.createElement("div");
      meta.className = "staged-meta";
      const nm = document.createElement("div");
      nm.className = "staged-name";
      nm.textContent = s.file.name;
      const sz = document.createElement("div");
      sz.className = "staged-size";
      sz.textContent = formatBytes(s.file.size);
      meta.appendChild(nm);
      meta.appendChild(sz);

      const xBtn = document.createElement("button");
      xBtn.type = "button";
      xBtn.className = "staged-x";
      xBtn.setAttribute("aria-label", `Remove ${s.file.name}`);
      xBtn.textContent = "×";
      xBtn.addEventListener("click", () => removeStagedFile(s.uid));

      row.appendChild(meta);
      row.appendChild(xBtn);
      stagedList.appendChild(row);
    });

    stagedSummary.textContent = `${count} item${count === 1 ? "" : "s"} selected (${formatBytes(total)} total)`;
    if (state.activeCat === "clipboard") {
      sendCtaLabel.textContent = "TAP TO SEND TEXT";
    } else if (count > 0) {
      sendCtaLabel.textContent = `TAP TO SEND ${count} FILE${count === 1 ? "" : "S"}`;
    } else {
      sendCtaLabel.textContent = "TAP TO BROWSE & SEND";
    }
  }

  function setCategory(cat) {
    state.activeCat = cat;
    catChips.forEach((chip) => {
      const active = chip.dataset.cat === cat;
      chip.classList.toggle("active", active);
      chip.setAttribute("aria-selected", active ? "true" : "false");
    });
    const isClip = cat === "clipboard";
    filesDropPane.classList.toggle("hidden", isClip);
    clipboardPane.classList.toggle("hidden", !isClip);
    if (!isClip) {
      if (CAT_ACCEPT[cat]) filePicker.setAttribute("accept", CAT_ACCEPT[cat]);
      else filePicker.removeAttribute("accept");
    }
    renderStagedFiles();
  }

  // ---------- Active Transfer Screen Updates (Screen 03) ----------
  function renderTransferScreen(opts) {
    const {
      direction = "Sending",
      fromName = "You",
      fromKind = deviceKind,
      toName = "Device",
      toKind = "desktop",
      fileName = "—",
      sent = 0,
      total = 0,
      speed = 0,
      peak = 0,
      etaText = "",
      routeLabel = "P2P DIRECT",
      routeCls = "p2p",
      fileCount = 1,
      paused = false,
      cancelled = false,
      allowPause = true,
    } = opts;

    const pct = total > 0 ? Math.min(100, Math.round((sent / total) * 100)) : 0;
    const offset = RING_CIRCUMFERENCE * (1 - pct / 100);

    xferDirectionSub.textContent = `${direction} ${fileCount} File${fileCount === 1 ? "" : "s"}`;
    xferLivePill.className = `coral-pill ${routeCls}`;
    xferLivePill.textContent = cancelled ? "Cancelled" : paused ? "Paused" : `${routeLabel} • ${formatBytes(speed)}/s`;
    xferRingFill.style.strokeDashoffset = String(offset);
    xferPct.textContent = cancelled ? "STOP" : `${pct}%`;
    xferStateLabel.textContent = cancelled ? "Cancelled" : paused ? "Paused" : "Complete";
    xferBytesLabel.textContent = `${formatBytes(sent)} of ${formatBytes(total)} ${direction === "Sending" ? "sent" : "received"}`;

    beamFromIcon.textContent = "";
    beamFromIcon.appendChild(deviceSvg(fromKind));
    beamFromName.textContent = fromName;
    beamToIcon.textContent = "";
    beamToIcon.appendChild(deviceSvg(toKind));
    beamToName.textContent = toName;
    beamStream.classList.toggle("paused", paused || cancelled);

    xferSpeedBadge.textContent = `${formatBytes(speed)}/s`;
    xferEtaLabel.textContent = cancelled ? "Transfer stopped" : paused ? "Tap Resume to continue" : (etaText || "Transferring…");
    xferPeakText.textContent = `Peak: ${formatBytes(peak)}/s • ${routeLabel}`;
    xferFileName.textContent = fileName;
    xferMiniFill.style.width = `${pct}%`;

    pauseTransferBtn.classList.toggle("hidden", !allowPause || cancelled);
    pauseTransferBtn.textContent = paused ? "RESUME TRANSFER" : "PAUSE TRANSFER";
    cancelTransferBtn.classList.toggle("hidden", cancelled);
  }

  // ---------- Auto-Save, Allow-Relay & Folder Preferences ----------
  function updateToggleUI() {
    // Auto-Save synced across ALL screens
    const on = state.autoDownload;
    discAutoSaveTitle.textContent = `Auto-Save: ${on ? "ON" : "OFF"}`;
    discAutoSaveSub.textContent = on ? "Saves files automatically" : "Manual download only";
    filesAutoSaveTitle.textContent = on ? "ON" : "OFF";
    filesAutoSaveIcon.textContent = on ? "✓" : "—";
    filesAutoSaveIcon.classList.toggle("off", !on);
    feedAutoSaveLabel.textContent = `Auto-save: ${on ? "ON" : "OFF"}`;
    feedAutoSaveIcon.textContent = on ? "✓" : "✕";
    settingsAutoSaveSwitch.classList.toggle("on", on);
    settingsAutoSaveSwitch.setAttribute("aria-checked", on ? "true" : "false");
    settingsAutoSaveDesc.textContent = on ? "Downloads on complete" : "Tap to save manually";

    // Allow Remote Relay
    const rel = state.allowRelay;
    settingsRelaySwitch.classList.toggle("on", rel);
    settingsRelaySwitch.setAttribute("aria-checked", rel ? "true" : "false");
    settingsRelayDesc.textContent = rel
      ? (HAS_E2E ? "Encrypted Fallback Active" : "Relay Fallback Active")
      : "Direct WebRTC P2P Only";
    discLanSub.textContent = rel ? "Fastest Local P2P" : "Direct P2P Only";
  }

  function toggleAutoSave() {
    state.autoDownload = !state.autoDownload;
    try { localStorage.setItem("ot_auto_download", state.autoDownload ? "1" : "0"); } catch {}
    updateToggleUI();
    toast(state.autoDownload ? "Auto-save turned ON" : "Auto-save turned OFF", "info");
  }

  function toggleAllowRelay() {
    state.allowRelay = !state.allowRelay;
    try { localStorage.setItem("ot_allow_relay", state.allowRelay ? "1" : "0"); } catch {}
    updateToggleUI();
    toast(
      state.allowRelay
        ? "Encrypted remote relay fallback enabled"
        : "Relay disabled — Direct P2P only",
      "info"
    );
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
      saveFolderBtnLabel.textContent = "Guide";
      settingsFolderSub.textContent = "Downloads (Tap for mobile folder guide)";
      feedFolderLabel.textContent = "Folder Guide";
      chooseFolderModalBtn.classList.add("hidden");
      forgetFolderBtn.classList.add("hidden");
      return;
    }
    chooseFolderModalBtn.classList.remove("hidden");
    if (state.saveDirHandle && state.saveDirPerm === "granted") {
      saveFolderBtnLabel.textContent = "Active ✓";
      settingsFolderSub.textContent = "Saving to Downloads\\OpenTransfer\\";
      feedFolderLabel.textContent = "OpenTransfer\\";
      forgetFolderBtn.classList.remove("hidden");
    } else if (state.saveDirHandle && state.saveDirPerm === "prompt") {
      saveFolderBtnLabel.textContent = "Re-enable";
      settingsFolderSub.textContent = "Tap to re-allow OpenTransfer folder";
      feedFolderLabel.textContent = "Enable Folder";
      forgetFolderBtn.classList.remove("hidden");
    } else {
      saveFolderBtnLabel.textContent = "Set Folder";
      settingsFolderSub.textContent = "Browser Default (Tap to isolate folder)";
      feedFolderLabel.textContent = "Set Folder";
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

  // ---------- Networking, Signaling & E2E Relay ----------
  function clearConnectTimer(peerId) {
    const t = state.connectTimers.get(peerId);
    if (t) {
      clearTimeout(t);
      state.connectTimers.delete(peerId);
    }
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
    if (!state.allowRelay) {
      state.connTypes.delete(peerId);
      renderRadar();
      renderTargetSelect();
      return;
    }
    state.connTypes.set(peerId, "relay");
    if (notifyPeer && state.ws && state.ws.readyState === WebSocket.OPEN) {
      try { sendRelayRaw(peerId, { type: "route-hint", mode: "relay" }); } catch {}
      if (HAS_E2E && !state.relayKeys.has(peerId)) {
        sendRelayPub(peerId, true).catch(() => {});
      }
    }
    renderRadar();
    renderTargetSelect();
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
    if (resetAutoTried) state.autoTried.delete(peerId);
  }

  function teardownAllPeers() {
    for (const pid of Array.from(new Set([...state.pcs.keys(), ...state.dcs.keys(), ...state.connTypes.keys(), ...state.autoTried]))) {
      teardownPeer(pid, true);
    }
    state.sameLanByPeer.clear();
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

    for (const p of deduped) {
      const prevLan = state.sameLanByPeer.get(p.id);
      if (prevLan !== undefined && prevLan !== Boolean(p.sameLan)) {
        teardownPeer(p.id, true);
        if (!p.sameLan && p.viaRoom) {
          toast(`${p.name} left your Wi-Fi (paired via Room ${p.viaRoom})`, "info");
        } else if (p.sameLan) {
          toast(`${p.name} is on your Wi-Fi!`, "ok");
        }
      }
      state.sameLanByPeer.set(p.id, Boolean(p.sameLan));
    }

    state.peers = deduped;
    renderRoomUI();
    renderRadar();
    renderTargetSelect();

    // Auto-switch host back to Discovery radar as soon as the peer joins the room
    if (
      state.autoCloseOnRoomPeer &&
      state.room &&
      state.activeView === "room" &&
      deduped.some((p) => p.viaRoom === state.room)
    ) {
      state.autoCloseOnRoomPeer = false;
      showView("discovery");
      toast(`Connected in Room ${state.room}!`, "ok");
    }

    for (const p of deduped) {
      if (state.autoTried.has(p.id) || state.connTypes.get(p.id) === "relay" || state.pcs.has(p.id)) {
        continue;
      }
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

  function updateConnectionStatusUI(online) {
    sigDot.className = `status-dot ${online ? "online" : "offline"}`;
    sigStatusPill.className = `coral-pill ${online ? "" : "offline"}`;
    sigStatusPill.textContent = online
      ? "Ready • P2P + Auto-Relay"
      : (navigator.onLine ? "Reconnecting…" : "Offline");
  }

  function connect(resetNetworkHint = false) {
    if (state.reconnectTimer) {
      clearTimeout(state.reconnectTimer);
      state.reconnectTimer = null;
    }
    stopPingTimer();
    if (state.ws) {
      try { state.ws.onclose = null; state.ws.onerror = null; state.ws.close(); } catch {}
      state.ws = null;
    }
    if (resetNetworkHint) {
      state.publicIpv4 = null;
      teardownAllPeers();
    }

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
      updateConnectionStatusUI(true);
      detectPublicIpv4(true);
      stopPingTimer();
      const sendPing = () => {
        if (!state.ws || state.ws.readyState !== WebSocket.OPEN) return;
        if (Date.now() - state.lastPongAt > PONG_TIMEOUT_MS) {
          connect(true);
          return;
        }
        try {
          state.lastPingSentAt = performance.now();
          state.ws.send(JSON.stringify({ type: "ping" }));
        } catch {
          connect(true);
        }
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
        pingLatencyStat.textContent = `${rtt}ms ping`;
      }

      if (msg.type === "welcome") {
        state.self = msg.self;
        state.iceServers = msg.iceServers || state.iceServers;
        state.turnConfigured = Boolean(msg.turnConfigured);
        state.room = msg.room || state.room;
        syncSelfLabels();
        renderRoomUI();
      } else if (msg.type === "peers" || (msg.type === "pong" && Array.isArray(msg.peers))) {
        applyPeers(msg.peers);
      } else if (msg.type === "room-joined") {
        state.room = msg.room;
        renderRoomUI();
        if (state.pendingJoinClose) {
          state.pendingJoinClose = false;
          state.autoCloseOnRoomPeer = false;
          joinCodeInput.value = "";
          showView("discovery");
          toast(`Joined Room ${msg.room}!`, "ok");
        }
      } else if (msg.type === "room-left") {
        state.room = null;
        state.pendingJoinClose = false;
        state.autoCloseOnRoomPeer = false;
        renderRoomUI();
      } else if (msg.type === "signal") {
        await handleSignal(msg.from, msg.signal);
      } else if (msg.type === "relay") {
        handleIncomingRelay(msg.from, msg.fromPeer, msg.payload);
      }
    };

    ws.onclose = (ev) => {
      stopPingTimer();
      if (ev && ev.code === 4001) return;
      updateConnectionStatusUI(false);
      const delay = Math.min(3500, 500 * Math.pow(1.4, state.wsRetry++));
      state.reconnectTimer = setTimeout(() => connect(false), delay);
    };
  }

  function syncSelfLabels() {
    const nm = state.self ? state.self.name : "You";
    selfNameLabel.textContent = `${nm} (You)`;
    selfNameChip.textContent = nm;
    settingsName.textContent = nm;
    settingsMeta.textContent = `${osLabel} • ${deviceKind}`;
  }

  function handleNetworkSwitch() {
    if (!navigator.onLine) {
      stopPingTimer();
      teardownAllPeers();
      state.publicIpv4 = null;
      state.peers = [];
      renderRadar();
      renderTargetSelect();
      updateConnectionStatusUI(false);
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
    if (state.connTypes.get(peerId) !== "relay") {
      state.connTypes.set(peerId, "connecting");
    }
    renderRadar();
    renderTargetSelect();

    pc.onicecandidate = (e) => {
      if (e.candidate) sendSig(peerId, { candidate: e.candidate });
    };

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
        renderRadar();
        renderTargetSelect();
      } else if (pc.connectionState === "failed" || pc.connectionState === "closed") {
        settlePeerOnRelay(peerId, true);
      }
    };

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
      renderTargetSelect();
    };

    dc.onclose = () => {
      if (state.dcs.get(peerId) === dc) {
        state.dcs.delete(peerId);
        if (state.connTypes.get(peerId) !== "relay") {
          state.connTypes.delete(peerId);
        }
        renderRadar();
        renderTargetSelect();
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

  async function flushPendingIce(peerId, pc) {
    const q = state.pendingIce.get(peerId) || [];
    state.pendingIce.delete(peerId);
    for (const cand of q) {
      try { await pc.addIceCandidate(new RTCIceCandidate(cand)); } catch {}
    }
  }

  async function handleSignal(fromId, signal) {
    if (!signal) return;
    if (state.connTypes.get(fromId) === "relay" && !state.pcs.has(fromId)) return;
    state.autoTried.add(fromId);
    const pc = getOrCreatePeer(fromId);
    try {
      if (signal.sdp) {
        const desc = new RTCSessionDescription(signal.sdp);
        const offerCollision =
          desc.type === "offer" &&
          (state.makingOffer.get(fromId) || pc.signalingState !== "stable");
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
      if (dc && dc.readyState === "open") {
        return { kind: "webrtc", dc, route: getPeerStatus(peer) };
      }
      await new Promise((r) => setTimeout(r, 100));
    }

    if (!state.allowRelay) {
      throw new Error("Direct P2P failed and Remote Relay is OFF in Settings");
    }
    if (state.ws && state.ws.readyState === WebSocket.OPEN) {
      settlePeerOnRelay(peerId, true);
      return { kind: "relay", route: "relay" };
    }
    throw new Error("Connection lost — please refresh and try again");
  }

  // ---------- Control / Cancel / Pause ----------
  function sendControlToPeer(peerId, transport, payload) {
    try {
      if (transport && transport.kind === "webrtc" && transport.dc && transport.dc.readyState === "open") {
        transport.dc.send(JSON.stringify(payload));
        return;
      }
    } catch {}
    const dc = state.dcs.get(peerId);
    if (dc && dc.readyState === "open") {
      try { dc.send(JSON.stringify(payload)); return; } catch {}
    }
    sendRelay(peerId, payload).catch(() => {});
  }

  function wakePauseWaiters() {
    while (state.pauseWaiters.length) {
      const fn = state.pauseWaiters.shift();
      fn();
    }
  }

  function togglePauseOutgoing() {
    if (!state.activeOutgoing) return;
    state.transferPaused = !state.transferPaused;
    pauseTransferBtn.textContent = state.transferPaused ? "RESUME TRANSFER" : "PAUSE TRANSFER";
    beamStream.classList.toggle("paused", state.transferPaused);
    xferStateLabel.textContent = state.transferPaused ? "Paused" : "Complete";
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
    // Or cancel current incoming file if viewing Transfer screen as receiver
    const firstIncoming = state.incomingFiles.values().next().value;
    if (firstIncoming) {
      sendControlToPeer(firstIncoming.fromId, null, {
        type: "file-cancel",
        id: firstIncoming.meta.id,
        name: firstIncoming.meta.name,
        by: "receiver",
      });
      showIncomingCancelled(firstIncoming, "You cancelled this transfer");
      showView("discovery");
    }
  }

  // ---------- Incoming File Handling + Floating Overlay ----------
  function appendIncomingChunk(item, arrayBuf) {
    const byteLen = arrayBuf.byteLength;
    if (item.useOpfs) {
      opfsStore.write(item.meta.id, arrayBuf);
    } else {
      item.chunks.push(arrayBuf);
    }
    item.received += byteLen;
    item.lastChunkAt = performance.now();
    updateIncomingProgress(item, false);
  }

  function buildIncomingItemEl(item, onDismiss, onCancel) {
    const root = document.createElement("div");
    root.className = "incoming-item";

    const head = document.createElement("div");
    head.className = "incoming-head";
    const fromTxt = document.createElement("span");
    fromTxt.textContent = `Receiving from ${item.fromName}`;

    const right = document.createElement("div");
    right.style.display = "flex";
    right.style.alignItems = "center";
    right.style.gap = "6px";
    const pct = document.createElement("span");
    pct.style.fontFamily = "var(--font-mono)";
    pct.textContent = "0%";
    const viewBtn = document.createElement("button");
    viewBtn.type = "button";
    viewBtn.className = "bento-btn sm gold";
    viewBtn.textContent = "Open";
    viewBtn.addEventListener("click", () => showView("transfer"));
    const cancelBtn = document.createElement("button");
    cancelBtn.type = "button";
    cancelBtn.className = "bento-btn sm danger";
    cancelBtn.textContent = "Cancel";
    cancelBtn.addEventListener("click", onCancel);
    const dismiss = document.createElement("button");
    dismiss.type = "button";
    dismiss.className = "modal-x hidden";
    dismiss.style.width = "24px";
    dismiss.style.height = "24px";
    dismiss.style.fontSize = "14px";
    dismiss.textContent = "×";
    dismiss.addEventListener("click", onDismiss);

    right.appendChild(pct);
    right.appendChild(viewBtn);
    right.appendChild(cancelBtn);
    right.appendChild(dismiss);
    head.appendChild(fromTxt);
    head.appendChild(right);

    const fileEl = document.createElement("div");
    fileEl.className = "incoming-file";
    fileEl.textContent = item.meta.name;

    const track = document.createElement("div");
    track.className = "incoming-track";
    const fill = document.createElement("div");
    fill.className = "incoming-fill";
    track.appendChild(fill);

    const meta = document.createElement("div");
    meta.className = "incoming-meta";
    meta.textContent = `0 B / ${formatBytes(item.meta.size)}`;

    const actions = document.createElement("div");
    actions.className = "incoming-actions hidden";

    root.appendChild(head);
    root.appendChild(fileEl);
    root.appendChild(track);
    root.appendChild(meta);
    root.appendChild(actions);

    return { root, fromTxt, pct, fill, meta, actions, viewBtn, cancelBtn, dismiss };
  }

  function ensureIncomingRow(item) {
    let ref = state.incomingEls.get(item.meta.id);
    if (ref) return ref;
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
    ref = buildIncomingItemEl(item, dismissFn, cancelFn);
    ref.holdTimer = null;
    incomingOverlayList.prepend(ref.root);
    state.incomingEls.set(item.meta.id, ref);
    incomingOverlay.classList.toggle("hidden", incomingOverlayList.children.length === 0);
    return ref;
  }

  function updateIncomingProgress(item, force = false) {
    const now = performance.now();
    const total = Math.max(0, Number(item.meta.size) || 0);
    const pctNum = total > 0 ? Math.min(100, Math.round((item.received / total) * 100)) : 0;
    if (!force && now - item.lastRenderAt < 75 && pctNum === item.lastPct) return;
    item.lastRenderAt = now;
    item.lastPct = pctNum;

    const elapsed = Math.max(0.05, (now - item.startedAt) / 1000);
    const speed = item.received / elapsed;
    item.peakSpeed = Math.max(item.peakSpeed || 0, speed);
    const remain = total > item.received && speed > 0 ? (total - item.received) / speed : 0;
    const r = routeDisplay(item.route);

    const ref = ensureIncomingRow(item);
    ref.pct.textContent = total > 0 ? `${pctNum}%` : formatBytes(item.received);
    ref.fill.style.width = total > 0 ? `${pctNum}%` : "100%";
    ref.meta.textContent = `${formatBytes(item.received)} / ${formatBytes(total)} • ${formatBytes(speed)}/s (${r.label})`;

    // Mirror onto Screen 03 if no outgoing transfer is active
    if (!state.activeOutgoing) {
      renderTransferScreen({
        direction: "Receiving",
        fromName: item.fromName,
        fromKind: peerKind(item.fromId),
        toName: `${state.self ? state.self.name : "You"}`,
        toKind: deviceKind,
        fileName: item.meta.name,
        sent: item.received,
        total,
        speed,
        peak: item.peakSpeed,
        etaText: total > item.received ? formatEta(remain) : "Finishing…",
        routeLabel: r.label,
        routeCls: r.cls,
        fileCount: state.incomingFiles.size || 1,
        paused: false,
        cancelled: false,
        allowPause: false,
      });
    }
  }

  function completeIncomingBanner(item, url, saveInfo = {}) {
    const ref = ensureIncomingRow(item);
    ref.root.classList.add("done");
    ref.fromTxt.textContent = saveInfo.folderSaved
      ? "Saved to OpenTransfer\\"
      : saveInfo.autoDownloaded
        ? `Saved from ${item.fromName}`
        : `Received from ${item.fromName}`;
    ref.pct.textContent = "100%";
    ref.fill.style.width = "100%";
    ref.viewBtn.classList.add("hidden");
    ref.cancelBtn.classList.add("hidden");
    ref.dismiss.classList.remove("hidden");
    ref.meta.textContent = `${formatBytes(item.meta.size)} • Complete`;
    ref.actions.textContent = "";
    const dl = document.createElement("a");
    dl.className = "bento-btn sm mint";
    dl.href = url;
    dl.download = item.meta.name;
    dl.textContent = (saveInfo.folderSaved || saveInfo.autoDownloaded) ? "Save Again" : "Download";
    ref.actions.appendChild(dl);
    ref.actions.classList.remove("hidden");
    if (ref.holdTimer) clearTimeout(ref.holdTimer);
    ref.holdTimer = setTimeout(() => removeIncomingItem(item.meta.id), DONE_BANNER_HOLD_MS);
  }

  function showIncomingCancelled(item, reasonText) {
    if (item && item.useOpfs) {
      opfsStore.abort(item.meta.id, item.opfsName);
      item.useOpfs = false;
    }
    state.incomingFiles.delete(item.meta.id);
    const ref = ensureIncomingRow(item);
    ref.root.classList.remove("done");
    ref.root.classList.add("cancelled");
    ref.fromTxt.textContent = "Transfer cancelled";
    ref.pct.textContent = "STOP";
    ref.fill.style.width = "100%";
    ref.viewBtn.classList.add("hidden");
    ref.cancelBtn.classList.add("hidden");
    ref.dismiss.classList.remove("hidden");
    ref.meta.textContent = `${item.meta.name} • ${reasonText}`;
    if (ref.holdTimer) clearTimeout(ref.holdTimer);
    ref.holdTimer = setTimeout(() => removeIncomingItem(item.meta.id), 3200);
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
        toast(`Transfer of ${item.meta.name} from ${item.fromName} stopped`, "err");
      }
    }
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
      state.hasUnseenFeed = state.activeView !== "feed";
      updateFeedBadges();
      toast(`Text received from ${senderName}!`, "ok");
    } else if (meta.type === "file-start") {
      const now = performance.now();
      const item = {
        meta,
        chunks: [],
        received: 0,
        peakSpeed: 0,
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
      if (!closed || !closed.ok) throw new Error("Could not finalize file on disk");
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

    const totalFileBytes = state.received
      .filter((r) => r.kind === "file")
      .reduce((acc, r) => acc + (r.fileSize || 0), 0);
    const totalFileCount = state.received.filter((r) => r.kind === "file").length;
    state.lastCompleteBatch = {
      count: totalFileCount,
      totalBytes: totalFileBytes,
      folderSaved,
      folderLabel,
      autoDownloaded,
    };
    renderCompleteHero();

    if (state.activeView === "transfer" && !state.activeOutgoing && state.incomingFiles.size === 0) {
      showView("feed");
    } else {
      state.hasUnseenFeed = state.activeView !== "feed";
      updateFeedBadges();
    }

    if (folderSaved) toast(`Saved ${savedName} to ${folderLabel}/!`, "ok");
    else if (autoDownloaded) toast(`Downloaded ${item.meta.name}!`, "ok");
    else toast(`Received ${item.meta.name}!`, "ok");
  }

  function renderCompleteHero() {
    const b = state.lastCompleteBatch;
    if (!b || !b.count) {
      completeHero.classList.add("hidden");
      feedStatusPill.textContent = "Ready";
      return;
    }
    completeHero.classList.remove("hidden");
    feedStatusPill.textContent = "Transfer Completed";
    feedSavedPill.textContent = b.folderSaved
      ? `Saved in ${b.folderLabel}\\`
      : b.autoDownloaded
        ? "Saved to Device"
        : "Ready to Save";
    completeSub.textContent = `✨ ${b.count} File${b.count === 1 ? "" : "s"} Received • ${formatBytes(b.totalBytes)} 🎉`;
    completeFolderPill.textContent = b.folderSaved
      ? `📁 Auto-saved to ${b.folderLabel}\\ folder`
      : b.autoDownloaded
        ? "📁 Auto-saved to Downloads folder"
        : "📁 Tap Save Again on any file below";
  }

  function handleIncomingRelay(fromId, fromPeer, payload) {
    if (!payload) return;
    if (payload.type === "e2e-pub") {
      handleE2ePub(fromId, payload).catch(() => {});
      return;
    }
    const prev = state.relayRecvQueue.get(fromId) || Promise.resolve();
    const next = prev.then(() => processIncomingRelay(fromId, fromPeer, payload)).catch(() => {});
    state.relayRecvQueue.set(fromId, next);
  }

  async function processIncomingRelay(fromId, fromPeer, payload) {
    const dc = state.dcs.get(fromId);
    if (!dc || dc.readyState !== "open") {
      state.connTypes.set(fromId, "relay");
      renderRadar();
      renderTargetSelect();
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
        if (payload.type === "e2e-enc") {
          const inner = JSON.parse(new TextDecoder().decode(plainBuf));
          handleIncomingMeta(fromId, fromPeer, inner, "relay");
        } else {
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

  // ---------- Sending Text & Files ----------
  async function sendTextToSelected() {
    const peerId = state.selectedPeerId;
    const text = msgInput.value;
    if (!peerId) {
      toast("Select a device on Discovery first", "err");
      return;
    }
    if (!text.trim()) {
      toast("Paste or type some text first", "info");
      return;
    }
    sendCtaBtn.disabled = true;
    try {
      const t = await getTransport(peerId);
      if (t.kind === "webrtc") {
        t.dc.send(JSON.stringify({ type: "text", text }));
        toast(`Text sent directly to ${peerName(peerId)}!`, "ok");
      } else {
        await sendRelay(peerId, { type: "text", text });
        toast(`Text sent to ${peerName(peerId)} (${HAS_E2E ? "E2E relay" : "relay"})!`, "ok");
      }
      msgInput.value = "";
    } catch (e) {
      toast(e.message, "err");
    } finally {
      sendCtaBtn.disabled = !state.peers.length;
    }
  }

  async function sendStagedFiles() {
    const peerId = state.selectedPeerId;
    if (!peerId) {
      toast("Select a device on Discovery first", "err");
      showView("discovery");
      return;
    }
    const batch = state.stagedFiles.map((s) => s.file);
    if (!batch.length) {
      filePicker.click();
      return;
    }

    state.cancelBatch = false;
    state.transferPaused = false;
    let wasCancelled = false;
    const totalBatchBytes = batch.reduce((a, f) => a + (f.size || 0), 0);
    let batchSent = 0;
    let peakSpeed = 0;
    const batchStarted = performance.now();

    try {
      const t = await getTransport(peerId);
      if (t.kind === "webrtc") t.dc.bufferedAmountLowThreshold = 256 * 1024;
      const rInfo = routeDisplay(t.route);
      showView("transfer");

      for (const file of batch) {
        if (state.cancelBatch) { wasCancelled = true; break; }
        const id = Math.random().toString(36).slice(2);
        state.activeOutgoing = { id, peerId, name: file.name, transport: t };

        renderTransferScreen({
          direction: "Sending",
          fromName: state.self ? state.self.name : "You",
          fromKind: deviceKind,
          toName: peerName(peerId),
          toKind: peerKind(peerId),
          fileName: file.name,
          sent: batchSent,
          total: totalBatchBytes,
          speed: 0,
          peak: peakSpeed,
          etaText: "Starting…",
          routeLabel: rInfo.label,
          routeCls: rInfo.cls,
          fileCount: batch.length,
          paused: false,
          cancelled: false,
          allowPause: true,
        });

        if (t.kind === "webrtc") {
          t.dc.send(JSON.stringify({ type: "file-start", id, name: file.name, size: file.size, mime: file.type }));
        } else {
          await sendRelay(peerId, { type: "file-start", id, name: file.name, size: file.size, mime: file.type });
        }

        let offset = 0;
        while (offset < file.size) {
          while (state.transferPaused && !state.cancelBatch && !state.cancelledOutgoing.has(id)) {
            await new Promise((resolve) => state.pauseWaiters.push(resolve));
          }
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
          batchSent += byteLen;
          const elapsed = Math.max(0.08, (performance.now() - batchStarted) / 1000);
          const speed = batchSent / elapsed;
          peakSpeed = Math.max(peakSpeed, speed);
          const remain = totalBatchBytes > batchSent && speed > 0 ? (totalBatchBytes - batchSent) / speed : 0;

          renderTransferScreen({
            direction: "Sending",
            fromName: state.self ? state.self.name : "You",
            fromKind: deviceKind,
            toName: peerName(peerId),
            toKind: peerKind(peerId),
            fileName: file.name,
            sent: batchSent,
            total: totalBatchBytes,
            speed,
            peak: peakSpeed,
            etaText: formatEta(remain),
            routeLabel: rInfo.label,
            routeCls: rInfo.cls,
            fileCount: batch.length,
            paused: state.transferPaused,
            cancelled: false,
            allowPause: true,
          });
        }

        if (wasCancelled || state.cancelledOutgoing.has(id)) {
          renderTransferScreen({
            direction: "Sending",
            fromName: state.self ? state.self.name : "You",
            fromKind: deviceKind,
            toName: peerName(peerId),
            toKind: peerKind(peerId),
            fileName: file.name,
            sent: batchSent,
            total: totalBatchBytes,
            speed: 0,
            peak: peakSpeed,
            etaText: "Transfer cancelled",
            routeLabel: rInfo.label,
            routeCls: "offline",
            fileCount: batch.length,
            paused: false,
            cancelled: true,
            allowPause: false,
          });
          toast("Transfer cancelled", "info");
          break;
        }

        if (t.kind === "webrtc") {
          t.dc.send(JSON.stringify({ type: "file-end", id }));
        } else {
          await sendRelay(peerId, { type: "file-end", id });
        }
      }

      if (!wasCancelled) {
        clearStagedFiles();
        toast(`Sent ${batch.length} file${batch.length === 1 ? "" : "s"} (${rInfo.label})!`, "ok");
        setTimeout(() => {
          if (!state.activeOutgoing && state.incomingFiles.size === 0 && state.activeView === "transfer") {
            showView("files");
          }
        }, 1200);
      } else {
        setTimeout(() => {
          if (!state.activeOutgoing && state.activeView === "transfer") showView("files");
        }, 1500);
      }
    } catch (e) {
      toast(e.message, "err");
      if (state.activeView === "transfer") showView("files");
    } finally {
      state.activeOutgoing = null;
      state.cancelBatch = false;
      state.transferPaused = false;
      wakePauseWaiters();
    }
  }

  // ---------- Received Feed Rendering (Screen 04) ----------
  function addReceived(item) {
    state.received.unshift(item);
    recvCount.textContent = String(state.received.length);
    updateFeedBadges();
    renderReceivedFeed();
  }

  function renderReceivedFeed() {
    recvList.textContent = "";
    if (!state.received.length) {
      const empty = document.createElement("div");
      empty.className = "recv-empty";
      empty.innerHTML = "Nothing received yet. Select a device on <strong>Discovery</strong> to start transferring!";
      recvList.appendChild(empty);
      return;
    }

    state.received.forEach((it) => {
      if (it.kind === "text") {
        const card = document.createElement("div");
        card.className = "recv-card text-card";
        const head = document.createElement("div");
        head.className = "recv-card-head";
        head.textContent = `From ${it.fromName} • ${routeDisplay(it.route).label}`;
        const pre = document.createElement("pre");
        pre.className = "recv-text-body";
        pre.textContent = it.text;
        const acts = document.createElement("div");
        acts.className = "recv-actions";
        const copyBtn = document.createElement("button");
        copyBtn.type = "button";
        copyBtn.className = "bento-btn sm gold";
        copyBtn.textContent = "Copy Text";
        copyBtn.addEventListener("click", async () => {
          try { await navigator.clipboard.writeText(it.text); toast("Copied!", "ok"); }
          catch { toast("Select text to copy", "info"); }
        });
        acts.appendChild(copyBtn);
        card.appendChild(head);
        card.appendChild(pre);
        card.appendChild(acts);
        recvList.appendChild(card);
        return;
      }

      const card = document.createElement("div");
      card.className = "recv-card";
      if (it.mime && it.mime.startsWith("image/")) {
        const img = document.createElement("img");
        img.className = "recv-preview";
        img.src = it.url;
        img.alt = it.fileName;
        card.appendChild(img);
      } else {
        const prev = document.createElement("div");
        prev.className = "recv-preview";
        prev.textContent = fileIconEmoji(it.mime, it.fileName);
        card.appendChild(prev);
      }

      const name = document.createElement("div");
      name.className = "recv-file-name";
      name.textContent = it.fileName;
      name.title = it.fileName;
      const meta = document.createElement("div");
      meta.className = "recv-file-meta";
      meta.textContent = `${formatBytes(it.fileSize)}${it.storage === "disk" ? " • Disk" : ""}`;
      const saved = document.createElement("div");
      saved.className = "recv-saved-tag";
      saved.textContent = it.folderSaved
        ? `✓ ${it.folderLabel || "OpenTransfer"}/`
        : it.autoDownloaded
          ? "✓ Auto-Saved"
          : `From ${it.fromName}`;

      const acts = document.createElement("div");
      acts.className = "recv-actions";
      const dl = document.createElement("a");
      dl.className = "bento-btn sm soft";
      dl.href = it.url;
      dl.download = it.fileName;
      dl.textContent = (it.folderSaved || it.autoDownloaded) ? "Save Again" : "Download";
      acts.appendChild(dl);

      if (typeof navigator.share === "function" && typeof navigator.canShare === "function") {
        const sh = document.createElement("button");
        sh.type = "button";
        sh.className = "bento-btn sm cream";
        sh.textContent = "Files";
        sh.addEventListener("click", async () => {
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
        acts.appendChild(sh);
      }

      card.appendChild(name);
      card.appendChild(meta);
      card.appendChild(saved);
      card.appendChild(acts);
      recvList.appendChild(card);
    });
  }

  function releaseReceivedResources() {
    for (const it of state.received) {
      if (it.url) { try { URL.revokeObjectURL(it.url); } catch {} }
      if (it.opfsName) opfsStore.deleteFile(it.opfsName);
    }
    state.received = [];
    state.lastCompleteBatch = null;
    state.hasUnseenFeed = false;
    recvCount.textContent = "0";
    updateFeedBadges();
    renderCompleteHero();
    renderReceivedFeed();
  }

  // ---------- Event Wiring ----------
  navItems.forEach((btn) => {
    btn.addEventListener("click", () => showView(btn.dataset.tab));
  });
  brandHomeBtn.addEventListener("click", () => showView("discovery"));
  topRoomCard.addEventListener("click", () => showView("room"));
  discAutoSaveCard.addEventListener("click", toggleAutoSave);
  filesAutoSaveCard.addEventListener("click", toggleAutoSave);
  feedAutoSaveBtn.addEventListener("click", toggleAutoSave);
  settingsAutoSaveSwitch.addEventListener("click", toggleAutoSave);
  settingsRelaySwitch.addEventListener("click", toggleAllowRelay);

  discLanCard.addEventListener("click", () => {
    teardownAllPeers();
    state.lastRadarSig = "";
    ensureFreshConnection();
    toast("Refreshing local network…", "info");
  });

  rescanBtn.addEventListener("click", () => {
    teardownAllPeers();
    state.lastRadarSig = "";
    ensureFreshConnection();
    toast("Scanning network…", "info");
  });

  // Staging events
  catChips.forEach((chip) => chip.addEventListener("click", () => setCategory(chip.dataset.cat)));
  viewFeedQuickBtn.addEventListener("click", () => showView("feed"));
  peerSelect.addEventListener("change", () => {
    state.selectedPeerId = peerSelect.value || null;
    renderTargetSelect();
    renderRadar();
  });
  filesTargetCard.addEventListener("click", () => showView("discovery"));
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
  dropzone.addEventListener("drop", (e) => addStagedFiles(e.dataTransfer && e.dataTransfer.files));
  filePicker.addEventListener("change", () => {
    addStagedFiles(filePicker.files);
    filePicker.value = "";
  });
  clearStagedBtn.addEventListener("click", clearStagedFiles);

  pasteTextBtn.addEventListener("click", async () => {
    try {
      const txt = await navigator.clipboard.readText();
      if (txt) { msgInput.value = txt; toast("Pasted from clipboard!", "ok"); }
      else toast("Clipboard is empty", "info");
    } catch {
      toast("Tap inside the box and paste manually", "info");
    }
  });
  clearTextBtn.addEventListener("click", () => { msgInput.value = ""; });

  sendCtaBtn.addEventListener("click", () => {
    if (state.activeCat === "clipboard") sendTextToSelected();
    else sendStagedFiles();
  });

  // Transfer screen controls
  pauseTransferBtn.addEventListener("click", togglePauseOutgoing);
  cancelTransferBtn.addEventListener("click", cancelActiveTransfer);

  // Feed screen controls
  clearRecvBtn.addEventListener("click", releaseReceivedResources);
  feedDoneBtn.addEventListener("click", () => showView("discovery"));
  feedViewFolderBtn.addEventListener("click", () => {
    if (HAS_DIR_PICKER && state.saveDirHandle && state.saveDirPerm === "granted") {
      folderModal.classList.remove("hidden");
    } else {
      pickOrEnableOpenTransferFolder();
    }
  });
  feedShareLinkBtn.addEventListener("click", async () => {
    const url = state.room ? `${location.origin}/?room=${encodeURIComponent(state.room)}` : location.origin;
    try {
      if (navigator.share) await navigator.share({ title: "OpenTransfer", url });
      else { await navigator.clipboard.writeText(url); toast("Link copied!", "ok"); }
    } catch (err) {
      if (!err || err.name !== "AbortError") toast(url, "info");
    }
  });

  // Room Hub events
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
    try { await navigator.clipboard.writeText(roomShareUrl.textContent); toast("Copied room link!", "ok"); }
    catch { toast(roomShareUrl.textContent, "info"); }
  });
  inviteShareBtn.addEventListener("click", async () => {
    if (!state.room) {
      createRoomBtn.click();
      return;
    }
    const url = `${location.origin}/?room=${encodeURIComponent(state.room)}`;
    try {
      if (navigator.share) await navigator.share({ title: `OpenTransfer Room #${state.room}`, url });
      else { await navigator.clipboard.writeText(url); toast("Room invite link copied!", "ok"); }
    } catch (err) {
      if (!err || err.name !== "AbortError") toast(url, "info");
    }
  });

  // Rename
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
      renderHubDevicesTray();
    }
  }
  renameBtn.addEventListener("click", promptRename);
  settingsRenameBtn.addEventListener("click", promptRename);

  // Settings folder
  settingsFolderBtn.addEventListener("click", () => {
    if (HAS_DIR_PICKER && state.saveDirHandle && state.saveDirPerm === "granted") {
      folderModal.classList.remove("hidden");
    } else {
      pickOrEnableOpenTransferFolder();
    }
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
  document.querySelectorAll("[data-close]").forEach((el) => {
    el.addEventListener("click", () => $(el.dataset.close).classList.add("hidden"));
  });

  // Lifecycle listeners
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
  selfAvatar.appendChild(deviceSvg(deviceKind));
  settingsAvatar.appendChild(deviceSvg(deviceKind));
  filesTargetIcon.appendChild(deviceSvg("desktop"));
  beamFromIcon.appendChild(deviceSvg(deviceKind));
  beamToIcon.appendChild(deviceSvg("desktop"));
  updateToggleUI();
  renderRoomUI();
  renderTargetSelect();
  renderStagedFiles();
  renderCompleteHero();
  restoreSavedFolderHandle();
  syncSelfLabels();
  connect(false);
})();
