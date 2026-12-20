import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const ROOT = process.env.FLOP_ROOT || path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const POOL_FILE = path.join(ROOT, 'secrets', 'dwellir_rpc.json');
let cachedEndpoints = [];
let cachedMtime = 0;
let rrCursor = Math.floor(Math.random() * 100);
const COOL_FILE = path.join(ROOT, 'state', 'dwellir-cool.json');
const coolUntil = new Map();
let lastCoolReadMs = 0;
let lastCoolMtimeMs = 0;
function syncCoolFromDisk() {
  const now = Date.now();
  if (now - lastCoolReadMs < 4000) return;
  lastCoolReadMs = now;
  try {
    const st = fs.statSync(COOL_FILE);
    const raw = JSON.parse(fs.readFileSync(COOL_FILE, 'utf8'));
    const entries = Object.entries(raw || {});
    if (entries.length === 0 && st.mtimeMs !== lastCoolMtimeMs) {
      coolUntil.clear();
      lastCoolMtimeMs = st.mtimeMs;
      return;
    }
    lastCoolMtimeMs = st.mtimeMs;
    for (const [id, ts] of entries) {
      if (Number(ts) > (coolUntil.get(id) || 0)) coolUntil.set(id, Number(ts));
    }
  } catch {}
}
function saveCoolToDisk() {
  try {
    const now = Date.now();
    const merged = new Map();
    try {
      const disk = JSON.parse(fs.readFileSync(COOL_FILE, 'utf8'));
      for (const [id, ts] of Object.entries(disk || {})) {
        if (Number(ts) > now) merged.set(id, Number(ts));
      }
    } catch {}
    for (const [id, ts] of coolUntil.entries()) {
      if (ts > now && ts > (merged.get(id) || 0)) merged.set(id, ts);
    }
    const out = Object.fromEntries(merged.entries());
    const tmp = COOL_FILE + '.tmp.' + process.pid;
    fs.writeFileSync(tmp, JSON.stringify(out));
    fs.renameSync(tmp, COOL_FILE);
    try { lastCoolMtimeMs = fs.statSync(COOL_FILE).mtimeMs; } catch {}
  } catch {}
}

function loadPool() {
  try {
    const st = fs.statSync(POOL_FILE);
    if (st.mtimeMs !== cachedMtime) {
      const raw = JSON.parse(fs.readFileSync(POOL_FILE, 'utf8'));
      cachedEndpoints = Array.isArray(raw?.endpoints) ? raw.endpoints.filter(e => e?.wss && e?.http) : [];
      cachedMtime = st.mtimeMs;
    }
  } catch {
    cachedEndpoints = [];
  }
  return cachedEndpoints;
}

export function redactRpcUrl(text) {
  let s = String(text ?? '');
  const eps = loadPool();
  for (const e of eps) {
    const keyPart = String(e.wss).split('/').pop();
    if (keyPart && keyPart.length >= 12) {
      s = s.split(keyPart).join(`<${e.id || 'DWELLIR_KEY'}>`);
    }
  }
  return s.replace(/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/gi, '<REDACTED_KEY>');
}

export function pickDwellirEndpoints(kind = 'wss', count = 2) {
  const eps = loadPool();
  if (!eps.length) return [];
  syncCoolFromDisk();
  const now = Date.now();
  const avail = [];
  const n = eps.length;
  const start = (rrCursor++) % n;
  for (let i = 0; i < n; i++) {
    const e = eps[(start + i) % n];
    if ((coolUntil.get(e.id) || 0) <= now) {
      avail.push({ id: e.id, mask: e.mask, url: kind === 'http' ? e.http : e.wss });
      if (avail.length >= count) break;
    }
  }
  return avail;
}

function computeDailyCapCoolMs(now = Date.now()) {
  const d = new Date(now);
  const nextUtcReset = Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate() + 1, 0, 5, 0);
  const untilUtc = nextUtcReset - now;
  // Wake right after UTC 00:05 reset; cap at 4h so CET/rolling daily resets are also caught promptly
  return Math.max(10 * 60_000, Math.min(4 * 3600_000, untilUtc));
}

export function coolDwellirEndpoint(id, reasonOrBool = false) {
  if (!id) return;
  const now = Date.now();
  const rsn = typeof reasonOrBool === 'string' ? reasonOrBool : '';
  const is429 = /\b429\b|http_429|too many|rate.?limit/i.test(rsn);
  const isDailyCap = reasonOrBool === true || /\b40[13]\b|http_40[13]|quota|daily|exceeded|cap|exhaust/i.test(rsn);
  let ms;
  if (id === 'publicnode') {
    ms = is429 ? 20_000 : 60_000;
  } else if (is429 && !/\b40[13]\b|daily|quota/i.test(rsn)) {
    // Dwellir free plan: >20 RPS returns HTTP 429 -> brief 20-25s retry backoff
    ms = 20_000 + Math.floor(Math.random() * 5_000);
  } else if (isDailyCap) {
    // Dwellir free plan: 100k responses/day resets daily -> cool until UTC 00:05 (max 4h)
    ms = computeDailyCapCoolMs(now);
  } else {
    ms = 90_000;
  }
  coolUntil.set(id, now + ms);
  saveCoolToDisk();
}

export function getDwellirPoolSummary() {
  syncCoolFromDisk();
  const eps = loadPool();
  const now = Date.now();
  const active = eps.filter(e => (coolUntil.get(e.id) || 0) <= now).length;
  return {
    count: eps.length,
    active,
    keys: eps.map(e => `${e.id}(${e.mask})`),
  };
}

const DEFAULT_FREE_READ_ENDPOINTS = [
  {
    id: 'publicnode',
    mask: 'publicnode-free',
    weight: 2,
    wss: 'wss://flop-testnet-rpc.publicnode.com',
    http: 'https://flop-testnet-rpc.publicnode.com',
  },
];

export function getExtraReadEndpoints(kind = 'wss') {
  try {
    const raw = JSON.parse(fs.readFileSync(POOL_FILE, 'utf8'));
    const list = Array.isArray(raw?.extraReadEndpoints) && raw.extraReadEndpoints.length > 0
      ? raw.extraReadEndpoints
      : DEFAULT_FREE_READ_ENDPOINTS;
    return list.filter(e => e && (kind === 'http' ? e.http : e.wss)).map(e => ({
      id: e.id || 'extra_read',
      mask: e.mask || e.id || 'extra_read',
      weight: Number(e.weight || 2),
      url: kind === 'http' ? e.http : e.wss,
    }));
  } catch {
    return DEFAULT_FREE_READ_ENDPOINTS.map(e => ({
      id: e.id,
      mask: e.mask,
      weight: e.weight,
      url: kind === 'http' ? e.http : e.wss,
    }));
  }
}

let redactorInstalled = false;
export function installProcessRedactor() {
  if (redactorInstalled) return;
  redactorInstalled = true;
  for (const stream of [process.stdout, process.stderr]) {
    const origWrite = stream.write.bind(stream);
    stream.write = function redactedWrite(chunk, encoding, cb) {
      if (typeof chunk === 'string') {
        if (chunk.includes('dwellir.com')) {
          chunk = redactRpcUrl(chunk);
        }
      } else if (Buffer.isBuffer(chunk)) {
        const s = chunk.toString('utf8');
        if (s.includes('dwellir.com')) {
          chunk = Buffer.from(redactRpcUrl(s), 'utf8');
        }
      }
      return origWrite(chunk, encoding, cb);
    };
  }
}

export function pickWorkerEndpoints(kind = 'wss', count = 3) {
  syncCoolFromDisk();
  const dw = loadPool();
  const extra = getExtraReadEndpoints(kind);
  const slots = [];
  // Interleave weighted extra (PublicNode w=2) with Dwellir keys (w=1 each)
  const extraWeighted = [];
  for (const e of extra) {
    const w = Math.max(1, Math.min(3, Number(e.weight || 2)));
    for (let k = 0; k < w; k++) extraWeighted.push({ id: e.id, mask: e.mask || e.id, url: e.url });
  }
  const dwItems = dw.map(e => ({ id: e.id, mask: e.mask, url: kind === 'http' ? e.http : e.wss }));
  const maxLen = Math.max(extraWeighted.length, dwItems.length);
  for (let i = 0; i < maxLen; i++) {
    if (i < extraWeighted.length) slots.push(extraWeighted[i]);
    if (i < dwItems.length) slots.push(dwItems[i]);
  }
  if (!slots.length) return [];
  const now = Date.now();
  const avail = [];
  const seen = new Set();
  const n = slots.length;
  const start = (rrCursor++) % n;
  for (let i = 0; i < n; i++) {
    const item = slots[(start + i) % n];
    if (seen.has(item.id)) continue;
    if ((coolUntil.get(item.id) || 0) <= now) {
      seen.add(item.id);
      avail.push(item);
      if (avail.length >= count) break;
    }
  }
  return avail;
}
