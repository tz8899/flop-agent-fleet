import fs from 'node:fs';
import path from 'node:path';
import { ROOT, PROXIES_FILE, DEDICATED_IPS_FILE, parseProxyLine } from './proxy-pool.mjs';

export const BINDINGS_FILE = path.join(ROOT, 'state', 'proxy-bindings.json');

/**
 * Load all external proxies from proxies.txt (NEVER includes host native IP — Fail-Closed!).
 */
export function loadExternalProxiesMap() {
  const map = new Map(); // ip -> parsedEntry (with _proxyUrl in memory only)
  if (!fs.existsSync(PROXIES_FILE)) return map;
  for (const line of fs.readFileSync(PROXIES_FILE, 'utf8').split(/\r?\n/)) {
    const p = parseProxyLine(line);
    if (p && !p.isDirect && !map.has(p.ip)) {
      map.set(p.ip, p);
    }
  }
  return map;
}

/**
 * Deterministically bind each wallet slot (a001..a500) to a dedicated proxy IP,
 * spread evenly across distinct /24 subnets first, persisted WITHOUT credentials
 * in state/proxy-bindings.json ({ slot -> { ip, subnet24, boundAt } }).
 */
export function ensureProxyBindings(wallets) {
  const proxyMap = loadExternalProxiesMap();
  if (proxyMap.size === 0) {
    throw new Error('FAIL_CLOSED: proxies.txt has 0 external proxies; refusing to fall back to native IP');
  }

  let saved = { bindings: {} };
  if (fs.existsSync(BINDINGS_FILE)) {
    try { saved = JSON.parse(fs.readFileSync(BINDINGS_FILE, 'utf8')); } catch {}
  }
  if (!saved.bindings) saved.bindings = {};

  // Build /24-interleaved round-robin list of all external IPs so adjacent wallets sit on distinct /24s
  const bySubnet = new Map();
  for (const p of proxyMap.values()) {
    if (!bySubnet.has(p.subnet24)) bySubnet.set(p.subnet24, []);
    bySubnet.get(p.subnet24).push(p);
  }
  const interleaved = [];
  const queues = Array.from(bySubnet.values());
  let added = true;
  while (added) {
    added = false;
    for (const q of queues) {
      if (q.length > 0) {
        interleaved.push(q.shift());
        added = true;
      }
    }
  }

  // Track usage counts so new/rebound slots pick the least-assigned IP
  const usage = new Map(interleaved.map(p => [p.ip, 0]));
  for (const w of wallets) {
    const b = saved.bindings[w.slot];
    if (b?.ip && proxyMap.has(b.ip)) {
      usage.set(b.ip, (usage.get(b.ip) || 0) + 1);
    }
  }

  let changed = false;
  for (const w of wallets) {
    const cur = saved.bindings[w.slot];
    if (cur?.ip && proxyMap.has(cur.ip)) continue;

    // Pick least-used IP in interleaved /24-dispersed order
    let pick = interleaved[0];
    let minUse = Infinity;
    for (const cand of interleaved) {
      const u = usage.get(cand.ip) || 0;
      if (u < minUse) {
        minUse = u;
        pick = cand;
        if (u === 0) break;
      }
    }
    saved.bindings[w.slot] = {
      ip: pick.ip,
      subnet24: pick.subnet24,
      boundAt: new Date().toISOString(),
    };
    usage.set(pick.ip, (usage.get(pick.ip) || 0) + 1);
    changed = true;
  }

  if (changed || !fs.existsSync(BINDINGS_FILE)) {
    const tmp = BINDINGS_FILE + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify({
      updatedAt: new Date().toISOString(),
      walletCount: wallets.length,
      uniqueBoundIps: new Set(Object.values(saved.bindings).map(b => b.ip)).size,
      bindings: saved.bindings,
    }, null, 2));
    fs.renameSync(tmp, BINDINGS_FILE);
  }

  return { bindings: saved.bindings, proxyMap };
}

/**
 * Resolve the in-memory proxy URL for a bound wallet. Throws FAIL_CLOSED if unavailable.
 */
export function resolveBoundProxy(slot, bindings, proxyMap) {
  const b = bindings[slot];
  if (!b?.ip) throw new Error(`FAIL_CLOSED: wallet ${slot} has no proxy binding`);
  const entry = proxyMap.get(b.ip);
  if (!entry?._proxyUrl) throw new Error(`FAIL_CLOSED: bound proxy IP ${b.ip} for ${slot} missing from proxies.txt`);
  return entry;
}

/**
 * Hot-reload state/proxy-bindings.json if its mtime changed on disk.
 */
export function reloadBindingsIfChanged(currentBindings, currentMtimeMs = 0) {
  if (!fs.existsSync(BINDINGS_FILE)) return { bindings: currentBindings, mtimeMs: currentMtimeMs, reloaded: false };
  try {
    const st = fs.statSync(BINDINGS_FILE);
    if (st.mtimeMs <= currentMtimeMs) return { bindings: currentBindings, mtimeMs: currentMtimeMs, reloaded: false };
    const saved = JSON.parse(fs.readFileSync(BINDINGS_FILE, 'utf8'));
    if (saved?.bindings && typeof saved.bindings === 'object') {
      return { bindings: saved.bindings, mtimeMs: st.mtimeMs, reloaded: true };
    }
  } catch {}
  return { bindings: currentBindings, mtimeMs: currentMtimeMs, reloaded: false };
}

/**
 * Zero-Sybil Clean-IP Rebinding for strictly UNCLAIMED wallets ONLY.
 * NEVER touches any wallet that has ever claimed, received FLOP, or has a pending txHash!
 * Moves untouched 0-balance unclaimed wallets off burned/cooled Webshare IPs onto currently
 * clean eligible IPs (preferring clean IPs not shared with claimed snowball wallets).
 */
export function rebindUnclaimedToCleanIps(wallets, claimsState, pool, perClient) {
  const { bindings, proxyMap } = ensureProxyBindings(wallets);
  pool.loadState();

  const eligibleList = pool.entries.filter(e => !e.isDirect && proxyMap.has(e.ip) && pool.isEligible(e, perClient));
  if (eligibleList.length === 0) {
    return { bindings, proxyMap, reboundCount: 0, cleanIps: 0 };
  }
  const eligibleSet = new Set(eligibleList.map(e => e.ip));

  // Identify IPs bound to claimed / unknown_pending / funded wallets (NEVER touch those slots!)
  const claimedIps = new Set();
  const ipUsage = new Map(eligibleList.map(e => [e.ip, 0]));
  const isStrictlyUnclaimed = (slot) => {
    const rec = claimsState?.accounts?.[slot];
    if (!rec) return false;
    if (rec.status === 'claimed') return false;
    if (Number(rec.freeFlop || 0) > 0) return false;
    if (Number(rec.nonceCount || 0) > 0) return false;
    if (rec.txHash || rec.claimedAt || rec.pendingNonce) return false;
    return true;
  };

  for (const w of wallets) {
    const b = bindings[w.slot];
    if (!b?.ip) continue;
    if (!isStrictlyUnclaimed(w.slot)) {
      claimedIps.add(b.ip);
      if (ipUsage.has(b.ip)) ipUsage.set(b.ip, ipUsage.get(b.ip) + 1);
    }
  }

  // Build /24-interleaved list of eligible clean IPs, unshared-with-claimed FIRST
  const interleaveBySubnet = (items) => {
    const bySub = new Map();
    for (const p of items) {
      if (!bySub.has(p.subnet24)) bySub.set(p.subnet24, []);
      bySub.get(p.subnet24).push(p);
    }
    const out = [];
    const qs = Array.from(bySub.values());
    let more = true;
    while (more) {
      more = false;
      for (const q of qs) {
        if (q.length > 0) { out.push(q.shift()); more = true; }
      }
    }
    return out;
  };

  let dedicatedSet = new Set();
  if (fs.existsSync(DEDICATED_IPS_FILE)) {
    try {
      const dj = JSON.parse(fs.readFileSync(DEDICATED_IPS_FILE, 'utf8'));
      dedicatedSet = new Set(dj.ips || []);
    } catch {}
  }
  const dedUnshared = interleaveBySubnet(eligibleList.filter(e => dedicatedSet.has(e.ip) && !claimedIps.has(e.ip)));
  const otherUnshared = interleaveBySubnet(eligibleList.filter(e => !dedicatedSet.has(e.ip) && !claimedIps.has(e.ip)));
  const unsharedClean = [...dedUnshared, ...otherUnshared];
  const sharedClean = interleaveBySubnet(eligibleList.filter(e => claimedIps.has(e.ip)));
  const orderedClean = [...unsharedClean, ...sharedClean];
  const hasUnsharedClean = unsharedClean.length > 0;

  // Count existing unclaimed bindings that are ALREADY on clean IPs we want to keep
  const toRebind = [];
  for (const w of wallets) {
    if (!isStrictlyUnclaimed(w.slot)) continue;
    const cur = bindings[w.slot];
    const curClean = cur?.ip && eligibleSet.has(cur.ip);
    const curShared = cur?.ip && claimedIps.has(cur.ip);
    const curDedicated = cur?.ip && dedicatedSet.has(cur.ip);
    if (curClean && curDedicated && !curShared) {
      ipUsage.set(cur.ip, (ipUsage.get(cur.ip) || 0) + 1);
    } else {
      toRebind.push(w);
    }
  }

  let reboundCount = 0;
  for (const w of toRebind) {
    // Pick best clean IP: prefer unsharedClean (with weight bias) and lowest usage
    let best = orderedClean[0];
    let bestScore = Infinity;
    for (const cand of orderedClean) {
      const u = ipUsage.get(cand.ip) || 0;
      const sharedPenalty = claimedIps.has(cand.ip) ? 4.0 : 0;
      const nonDedPenalty = dedicatedSet.has(cand.ip) ? 0 : 1.5;
      const score = u + sharedPenalty + nonDedPenalty;
      if (score < bestScore) {
        bestScore = score;
        best = cand;
        if (score === 0) break;
      }
    }
    if (bindings[w.slot]?.ip !== best.ip) {
      bindings[w.slot] = {
        ip: best.ip,
        subnet24: best.subnet24,
        boundAt: new Date().toISOString(),
        reboundUnclaimed: true,
      };
      reboundCount++;
    }
    ipUsage.set(best.ip, (ipUsage.get(best.ip) || 0) + 1);
  }

  if (reboundCount > 0) {
    const tmp = BINDINGS_FILE + '.' + process.pid + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify({
      updatedAt: new Date().toISOString(),
      walletCount: wallets.length,
      uniqueBoundIps: new Set(Object.values(bindings).map(b => b.ip)).size,
      bindings,
    }, null, 2));
    fs.renameSync(tmp, BINDINGS_FILE);
  }

  return { bindings, proxyMap, reboundCount, cleanIps: eligibleList.length, unsharedCleanIps: unsharedClean.length };
}
