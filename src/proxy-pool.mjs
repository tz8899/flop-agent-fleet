import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { ProxyAgent, Agent, fetch as undiciFetch } from 'undici';

export const ROOT = process.env.FLOP_ROOT || path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
export const PROXIES_FILE = path.join(ROOT, 'proxies.txt');
export const EXTRA_PROXIES_FILE = path.join(ROOT, 'secrets', 'extra_proxies.txt');
export const WEBSHARE_KEY_FILE = path.join(ROOT, 'secrets', 'webshare.key');
export const COOLDOWN_FILE = path.join(ROOT, 'state', 'proxy-cooldowns.json');

const directAgent = new Agent({ connect: { timeout: 12_000 } });
const agentCache = new Map();

export function ipv4ToSubnet24(ip) {
  if (!ip || typeof ip !== 'string') return 'unknown/24';
  const m = ip.trim().match(/^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/);
  if (!m) return `other:${ip.slice(0, 16)}`;
  return `${m[1]}.${m[2]}.${m[3]}.0/24`;
}

export function maskIp(ip) {
  if (!ip) return 'unknown';
  const m = ip.match(/^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/);
  if (!m) return ip;
  return `${m[1]}.${m[2]}.${m[3]}.${m[4]}`;
}

/**
 * Parse standard proxy lines:
 *   - http://user:pass@host:port
 *   - https://user:pass@host:port
 *   - host:port:user:pass
 *   - host:port
 * Never returns or logs credentials in public metadata.
 */
export function parseProxyLine(rawLine) {
  const line = rawLine.trim();
  if (!line || line.startsWith('#')) return null;

  let proxyUrl;
  let host;
  let port;
  try {
    if (/^https?:\/\//i.test(line)) {
      const u = new URL(line);
      host = u.hostname;
      port = u.port || (u.protocol === 'https:' ? '443' : '80');
      proxyUrl = u.toString();
    } else {
      const parts = line.split(':');
      if (parts.length === 4) {
        const [h, p, user, pass] = parts;
        host = h;
        port = p;
        proxyUrl = `http://${encodeURIComponent(user)}:${encodeURIComponent(pass)}@${h}:${p}`;
      } else if (parts.length === 2) {
        const [h, p] = parts;
        host = h;
        port = p;
        proxyUrl = `http://${h}:${p}`;
      } else {
        return null;
      }
    }
  } catch {
    return null;
  }

  if (!host || !port) return null;
  const ip = host;
  const subnet24 = ipv4ToSubnet24(ip);
  const key = `${ip}:${port}`;
  return {
    key,
    ip,
    port: Number(port),
    subnet24,
    isDirect: false,
    label: `proxy:${maskIp(ip)}:${port}`,
    _proxyUrl: proxyUrl, // Private in-memory only
  };
}

export const DEDICATED_IPS_FILE = path.join(ROOT, 'state', 'dedicated-ips.json');

export async function syncWebshareToProxiesTxt(logger = console) {
  if (!fs.existsSync(WEBSHARE_KEY_FILE)) return { synced: false, reason: 'no_webshare_key' };
  const apiKeys = fs.readFileSync(WEBSHARE_KEY_FILE, 'utf8')
    .split(/\r?\n/)
    .map(s => s.trim())
    .filter(s => s && !s.startsWith('#'));
  if (apiKeys.length === 0) return { synced: false, reason: 'empty_webshare_key' };

  const fetchedLines = [];
  const seenIps = new Set();
  const primaryDedicatedIps = [];

  for (let kIdx = 0; kIdx < apiKeys.length; kIdx++) {
    const apiKey = apiKeys[kIdx];
    let url = 'https://proxy.webshare.io/api/v2/proxy/list/?mode=direct&page=1&page_size=100';
    while (url) {
      const res = await undiciFetch(url, {
        headers: { Authorization: `Token ${apiKey}`, 'User-Agent': 'flop-agent/1.0' },
        dispatcher: directAgent,
        signal: AbortSignal.timeout(15_000),
      });
      if (!res.ok) throw new Error(`Webshare API key#${kIdx + 1} HTTP ${res.status}`);
      const data = await res.json();
      for (const item of data.results || []) {
        if (item.valid && item.proxy_address && item.port && !seenIps.has(item.proxy_address)) {
          seenIps.add(item.proxy_address);
          fetchedLines.push(`http://${item.username}:${item.password}@${item.proxy_address}:${item.port}`);
          if (kIdx === 0) primaryDedicatedIps.push(item.proxy_address);
        }
      }
      url = data.next || null;
    }
  }

  if (primaryDedicatedIps.length > 0) {
    fs.mkdirSync(path.dirname(DEDICATED_IPS_FILE), { recursive: true });
    const dtmp = DEDICATED_IPS_FILE + '.' + process.pid + '.tmp';
    fs.writeFileSync(dtmp, JSON.stringify({ updatedAt: new Date().toISOString(), count: primaryDedicatedIps.length, ips: primaryDedicatedIps }, null, 2));
    fs.renameSync(dtmp, DEDICATED_IPS_FILE);
  }

  // Merge extra manual proxies if present so manual additions are preserved
  const extraLines = [];
  if (fs.existsSync(EXTRA_PROXIES_FILE)) {
    for (const l of fs.readFileSync(EXTRA_PROXIES_FILE, 'utf8').split(/\r?\n/)) {
      if (l.trim() && !l.trim().startsWith('#')) extraLines.push(l.trim());
    }
  }

  const merged = Array.from(new Set([...fetchedLines, ...extraLines]));
  if (merged.length > 0) {
    const tmp = PROXIES_FILE + '.tmp';
    fs.writeFileSync(tmp, merged.join('\n') + '\n', { mode: 0o600 });
    fs.renameSync(tmp, PROXIES_FILE);
    fs.chmodSync(PROXIES_FILE, 0o600);
  }
  return { synced: true, count: merged.length };
}

export function getDispatcher(entry) {
  if (!entry || entry.isDirect) return directAgent;
  let agent = agentCache.get(entry._proxyUrl);
  if (!agent) {
    agent = new ProxyAgent({
      uri: entry._proxyUrl,
      connections: 2,
      keepAliveTimeout: 120_000,
      connect: { timeout: 12_000 },
      requestTls: { timeout: 12_000 },
    });
    agentCache.set(entry._proxyUrl, agent);
  }
  return agent;
}

export function parseRetryAfterSeconds(headers, bodyRetryAfter) {
  const headerVal = headers?.get?.('retry-after');
  if (headerVal) {
    const trimmed = headerVal.trim();
    if (/^\d+$/.test(trimmed)) {
      return Math.max(1, Number(trimmed));
    }
    const parsedDate = Date.parse(trimmed);
    if (!Number.isNaN(parsedDate)) {
      return Math.max(1, Math.ceil((parsedDate - Date.now()) / 1000));
    }
  }
  if (typeof bodyRetryAfter === 'number' && Number.isFinite(bodyRetryAfter) && bodyRetryAfter > 0) {
    return Math.ceil(bodyRetryAfter);
  }
  return null;
}

export class ProxyPool {
  constructor({ includeDirect = true, directIp = process.env.DIRECT_HOST_IP || '0.0.0.0' } = {}) {
    this.includeDirect = includeDirect;
    this.directIp = directIp;
    this.entries = [];
    this.ipLastAttemptAt = new Map(); // in-memory per-IP WAF guard (never hammer 1 IP rapidly)
    this.subnetLastAttemptAt = new Map();
    this.state = {
      ipCooldownUntil: {},      // ip -> epochMs
      ipLastReason: {},         // ip -> string
      ipGrants: {},             // ip -> epochMs[]
      subnetCooldownUntil: {},  // subnet24 -> epochMs
      subnetLastReason: {},     // subnet24 -> string
      subnetGrants: {},         // subnet24 -> epochMs[]
      badProxies: {},           // ip -> { fails, until }
      ipLastFaucetAt: {},       // ip -> epochMs (cross-process >=66s guard)
    };
    this.loadState();
    this.reloadProxiesFile();
  }

  loadState() {
    if (!fs.existsSync(COOLDOWN_FILE)) return;
    try {
      const raw = JSON.parse(fs.readFileSync(COOLDOWN_FILE, 'utf8'));
      Object.assign(this.state, raw);
    } catch {}
  }

  saveState() {
    // Merge with latest on-disk state so concurrent flop-sniper & flop-fleet never clobber each other!
    if (fs.existsSync(COOLDOWN_FILE)) {
      try {
        const disk = JSON.parse(fs.readFileSync(COOLDOWN_FILE, 'utf8'));
        for (const [ip, ts] of Object.entries(disk.ipCooldownUntil || {})) {
          if (ts > (this.state.ipCooldownUntil[ip] || 0)) {
            this.state.ipCooldownUntil[ip] = ts;
            if (disk.ipLastReason?.[ip]) this.state.ipLastReason[ip] = disk.ipLastReason[ip];
          }
        }
        for (const [sub, ts] of Object.entries(disk.subnetCooldownUntil || {})) {
          if (ts > (this.state.subnetCooldownUntil[sub] || 0)) {
            this.state.subnetCooldownUntil[sub] = ts;
            if (disk.subnetLastReason?.[sub]) this.state.subnetLastReason[sub] = disk.subnetLastReason[sub];
          }
        }
        if (!this.state.ipLastFaucetAt) this.state.ipLastFaucetAt = {};
        for (const [ip, ts] of Object.entries(disk.ipLastFaucetAt || {})) {
          if (ts > (this.state.ipLastFaucetAt[ip] || 0)) this.state.ipLastFaucetAt[ip] = ts;
        }
        for (const [ip, arr] of Object.entries(disk.ipGrants || {})) {
          const merged = Array.from(new Set([...(this.state.ipGrants[ip] || []), ...(arr || [])])).sort((a, b) => a - b);
          if (merged.length) this.state.ipGrants[ip] = merged;
        }
        for (const [sub, arr] of Object.entries(disk.subnetGrants || {})) {
          const merged = Array.from(new Set([...(this.state.subnetGrants[sub] || []), ...(arr || [])])).sort((a, b) => a - b);
          if (merged.length) this.state.subnetGrants[sub] = merged;
        }
      } catch {}
    }
    this.pruneOldGrants();
    fs.mkdirSync(path.dirname(COOLDOWN_FILE), { recursive: true });
    const tmp = COOLDOWN_FILE + '.' + process.pid + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify({
      updatedAt: new Date().toISOString(),
      ...this.state,
    }, null, 2));
    fs.renameSync(tmp, COOLDOWN_FILE);
  }

  recordFaucetAttempt(entry) {
    if (!this.state.ipLastFaucetAt) this.state.ipLastFaucetAt = {};
    this.state.ipLastFaucetAt[entry.ip] = Date.now();
  }

  isPacedReady(entry, minSpacingMs = 66_000) {
    const last = (this.state.ipLastFaucetAt && this.state.ipLastFaucetAt[entry.ip]) || 0;
    return (Date.now() - last) >= minSpacingMs;
  }

  pruneOldGrants(windowMs = 86_400_000) {
    const cutoff = Date.now() - windowMs;
    for (const [ip, arr] of Object.entries(this.state.ipGrants)) {
      const kept = (arr || []).filter(t => t > cutoff);
      if (kept.length) this.state.ipGrants[ip] = kept;
      else delete this.state.ipGrants[ip];
    }
    for (const [sub, arr] of Object.entries(this.state.subnetGrants)) {
      const kept = (arr || []).filter(t => t > cutoff);
      if (kept.length) this.state.subnetGrants[sub] = kept;
      else delete this.state.subnetGrants[sub];
    }
    const now = Date.now();
    for (const [ip, until] of Object.entries(this.state.ipCooldownUntil)) {
      if (until <= now) {
        delete this.state.ipCooldownUntil[ip];
        delete this.state.ipLastReason[ip];
      }
    }
    for (const [sub, until] of Object.entries(this.state.subnetCooldownUntil)) {
      if (until <= now) {
        delete this.state.subnetCooldownUntil[sub];
        delete this.state.subnetLastReason[sub];
      }
    }
    for (const [ip, info] of Object.entries(this.state.badProxies)) {
      if (!info || info.until <= now) delete this.state.badProxies[ip];
    }
  }

  reloadProxiesFile() {
    const byIp = new Map();
    if (fs.existsSync(PROXIES_FILE)) {
      const lines = fs.readFileSync(PROXIES_FILE, 'utf8').split(/\r?\n/);
      for (const line of lines) {
        const parsed = parseProxyLine(line);
        if (parsed && !byIp.has(parsed.ip)) {
          byIp.set(parsed.ip, parsed);
        }
      }
    }
    if (this.includeDirect && this.directIp && !byIp.has(this.directIp)) {
      byIp.set(this.directIp, {
        key: `direct:${this.directIp}`,
        ip: this.directIp,
        port: 0,
        subnet24: ipv4ToSubnet24(this.directIp),
        isDirect: true,
        label: `direct:${maskIp(this.directIp)}`,
        _proxyUrl: null,
      });
    }
    this.entries = Array.from(byIp.values());
    return this.entries.length;
  }

  isEligible(entry, perClient = {}) {
    const now = Date.now();
    const ipCap = Number(perClient.ipGrantsPerDay || 1);
    const rangeCap = Number(perClient.ipRangeGrantsPerDay || 20);
    const windowMs = Number(perClient.ipCooldownSeconds || 86400) * 1000;
    const cutoff = now - windowMs;

    if ((this.state.ipCooldownUntil[entry.ip] || 0) > now) return false;
    if ((this.state.subnetCooldownUntil[entry.subnet24] || 0) > now) return false;
    if ((this.state.badProxies[entry.ip]?.until || 0) > now) return false;

    const ipUsed = (this.state.ipGrants[entry.ip] || []).filter(t => t > cutoff).length;
    if (ipUsed >= ipCap) return false;

    const subUsed = (this.state.subnetGrants[entry.subnet24] || []).filter(t => t > cutoff).length;
    if (subUsed >= rangeCap) return false;

    return true;
  }

  /**
   * Build one staggered wave: at most 1 clean IP per distinct /24 subnet,
   * ordered by freshest /24 subnet first, and preferring zero-grant IPs before partially-used IPs.
   */
  selectStaggeredWave(perClient = {}, maxWaveSize = 40) {
    this.pruneOldGrants(Number(perClient.ipCooldownSeconds || 86400) * 1000);
    const bySubnet = new Map();
    for (const e of this.entries) {
      if (!this.isEligible(e, perClient)) continue;
      if (!bySubnet.has(e.subnet24)) bySubnet.set(e.subnet24, []);
      bySubnet.get(e.subnet24).push(e);
    }

    const wave = [];
    const subnetEntries = Array.from(bySubnet.entries()).sort((a, b) => {
      const aUsed = (this.state.subnetGrants[a[0]] || []).length;
      const bUsed = (this.state.subnetGrants[b[0]] || []).length;
      return aUsed - bUsed;
    });

    for (const [, list] of subnetEntries) {
      // Pick cleanest IP in this /24 (fewest grants used, proxies preferred before direct so host native IP stays clean fallback or equal)
      list.sort((x, y) => {
        const xu = (this.state.ipGrants[x.ip] || []).length;
        const yu = (this.state.ipGrants[y.ip] || []).length;
        if (xu !== yu) return xu - yu;
        if (x.isDirect !== y.isDirect) return x.isDirect ? 1 : -1;
        return 0;
      });
      wave.push(list[0]);
      if (wave.length >= maxWaveSize) break;
    }
    return wave;
  }

  markAttempt(entry) {
    const now = Date.now();
    this.ipLastAttemptAt.set(entry.ip, now);
    this.subnetLastAttemptAt.set(entry.subnet24, now);
  }

  /**
   * Pick 1 eligible clean IP respecting strict per-IP WAF cooldown (minIpSpacingMs >= 95s)
   * and spreading attempts evenly across distinct /24 subnets (least-recently-tried /24 first).
   */
  pickNextPaced(perClient = {}, minIpSpacingMs = 95_000) {
    const now = Date.now();
    this.pruneOldGrants(Number(perClient.ipCooldownSeconds || 86400) * 1000);

    let best = null;
    let bestScore = Infinity;
    for (const e of this.entries) {
      if (!this.isEligible(e, perClient)) continue;
      const lastIp = this.ipLastAttemptAt.get(e.ip) || 0;
      if (now - lastIp < minIpSpacingMs) continue;

      const lastSub = this.subnetLastAttemptAt.get(e.subnet24) || 0;
      const ipUsed = (this.state.ipGrants[e.ip] || []).length;
      // Prefer least-recently-used /24 subnet, then least-recently-used IP, then fewest grants
      const score = lastSub + ipUsed * 5_000 + (e.isDirect ? 2_000 : 0);
      if (score < bestScore) {
        bestScore = score;
        best = e;
      }
    }
    if (best) this.markAttempt(best);
    return best;
  }

  recordGrant(entry, perClient = {}) {
    const now = Date.now();
    const ipCap = Number(perClient.ipGrantsPerDay || 1);
    const rangeCap = Number(perClient.ipRangeGrantsPerDay || 20);
    const cooldownMs = Number(perClient.ipCooldownSeconds || 86400) * 1000;

    if (!this.state.ipGrants[entry.ip]) this.state.ipGrants[entry.ip] = [];
    this.state.ipGrants[entry.ip].push(now);

    if (!this.state.subnetGrants[entry.subnet24]) this.state.subnetGrants[entry.subnet24] = [];
    this.state.subnetGrants[entry.subnet24].push(now);

    const cutoff = now - cooldownMs;
    const ipRecent = this.state.ipGrants[entry.ip].filter(t => t > cutoff);
    if (ipRecent.length >= ipCap) {
      this.state.ipCooldownUntil[entry.ip] = ipRecent[0] + cooldownMs;
      this.state.ipLastReason[entry.ip] = `local_ip_cap_${ipCap}`;
    }

    const subRecent = this.state.subnetGrants[entry.subnet24].filter(t => t > cutoff);
    if (subRecent.length >= rangeCap) {
      this.state.subnetCooldownUntil[entry.subnet24] = subRecent[0] + cooldownMs;
      this.state.subnetLastReason[entry.subnet24] = `local_subnet24_cap_${rangeCap}`;
    }
  }

  recordCooldownIp(entry, seconds, reason = 'http_429') {
    const sec = Math.max(10, Number(seconds || 86400));
    this.state.ipCooldownUntil[entry.ip] = Date.now() + sec * 1000;
    this.state.ipLastReason[entry.ip] = `${reason} (${sec}s)`;
  }

  recordCooldownSubnet(entry, seconds, reason = 'subnet24_429') {
    const sec = Math.max(30, Number(seconds || 3600));
    this.state.subnetCooldownUntil[entry.subnet24] = Date.now() + sec * 1000;
    this.state.subnetLastReason[entry.subnet24] = `${reason} (${sec}s)`;
  }

  recordNetworkError(entry) {
    const prev = this.state.badProxies[entry.ip]?.fails || 0;
    const fails = prev + 1;
    // Exponential backoff 60s -> 300s -> 1800s so dead proxy doesn't stall gate open
    const backoffSec = Math.min(1800, 60 * Math.pow(3, fails - 1));
    this.state.badProxies[entry.ip] = { fails, until: Date.now() + backoffSec * 1000 };
  }

  summary(perClient = { ipGrantsPerDay: 3, ipRangeGrantsPerDay: 20, ipCooldownSeconds: 86400 }) {
    this.pruneOldGrants(Number(perClient.ipCooldownSeconds || 86400) * 1000);
    const subnets = new Set(this.entries.map(e => e.subnet24));
    const eligibleEntries = this.entries.filter(e => this.isEligible(e, perClient));
    const eligibleSubnets = new Set(eligibleEntries.map(e => e.subnet24));

    // Estimate remaining theoretical claims in current 24h window
    const bySub = new Map();
    for (const e of eligibleEntries) {
      if (!bySub.has(e.subnet24)) bySub.set(e.subnet24, []);
      bySub.get(e.subnet24).push(e);
    }
    let estRemainingCapacity = 0;
    const ipCap = Number(perClient.ipGrantsPerDay || 1);
    const rangeCap = Number(perClient.ipRangeGrantsPerDay || 20);
    for (const [sub, list] of bySub.entries()) {
      const subUsed = (this.state.subnetGrants[sub] || []).length;
      const subLeft = Math.max(0, rangeCap - subUsed);
      let ipsLeft = 0;
      for (const e of list) {
        const u = (this.state.ipGrants[e.ip] || []).length;
        ipsLeft += Math.max(0, ipCap - u);
      }
      estRemainingCapacity += Math.min(subLeft, ipsLeft);
    }

    return {
      totalIps: this.entries.length,
      totalSubnets24: subnets.size,
      eligibleIps: eligibleEntries.length,
      eligibleSubnets24: eligibleSubnets.size,
      ipCooldownCount: Object.keys(this.state.ipCooldownUntil).length,
      subnetCooldownCount: Object.keys(this.state.subnetCooldownUntil).length,
      badProxyCount: Object.keys(this.state.badProxies).length,
      est24hCapacityRemaining: estRemainingCapacity,
    };
  }
}
