import './http-fetch-fix.mjs';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { spawn } from 'node:child_process';
import { fetch as undiciFetch, ProxyAgent, Agent } from 'undici';
import { ApiPromise, HttpProvider } from '@polkadot/api';
import { Keyring } from '@polkadot/keyring';
import { cryptoWaitReady, encodeAddress } from '@polkadot/util-crypto';
import { hexToU8a } from '@polkadot/util';
import {
  D10_AGENT_CLAIM_PATH,
  D10_FAUCET_GENESIS_HASH,
  d10AgentClaimMessage,
  FLOP_NETWORK_PROFILES,
  SUPPORTED_SPEC_VERSIONS,
} from '@flop-labs/sdk';
import { ROOT, ProxyPool, getDispatcher, parseRetryAfterSeconds, syncWebshareToProxiesTxt } from './proxy-pool.mjs';
import { ensureProxyBindings, resolveBoundProxy, reloadBindingsIfChanged, loadExternalProxiesMap } from './proxy-bindings.mjs';
import { pickDwellirEndpoints, coolDwellirEndpoint, redactRpcUrl, getDwellirPoolSummary, getExtraReadEndpoints, installProcessRedactor } from './dwellir-pool.mjs';
import { readMinerCapacity } from '../node_modules/@flop-labs/sdk/dist/compute-channel/capacity-reservation.js';
installProcessRedactor();

// Global resilience guards — never crash 24/7 daemon on transient WS/HTTP errors
process.on('unhandledRejection', (err) => {
  console.log(`[${new Date().toISOString()}] [WARN] unhandledRejection: ${redactRpcUrl(String(err?.message || err)).slice(0, 240)}`);
});
process.on('uncaughtException', (err) => {
  console.log(`[${new Date().toISOString()}] [WARN] uncaughtException: ${redactRpcUrl(String(err?.message || err)).slice(0, 240)}`);
});

const VAULT_FILE = path.join(ROOT, 'vault', 'wallets.json');
const COMMUNITY_MINERS_FILE = path.join(ROOT, 'miners.json');
const LIVE_MINERS_FILE = path.join(ROOT, 'state', 'miners-live.json');
const RECLAIMS_FILE = path.join(ROOT, 'state', 'pending-reclaims.json');
const FLEET_STATE_FILE = path.join(ROOT, 'state', 'fleet-state.json');
const FLEET_STATUS_FILE = path.join(ROOT, 'state', 'fleet-status.json');
const WORKER_SCRIPT = path.join(ROOT, 'src', 'session-worker.mjs');
const SDK_PKG_FILE = path.join(ROOT, 'node_modules', '@flop-labs', 'sdk', 'package.json');
const INSTALLED_SDK_VERSION = (() => {
  try { return JSON.parse(fs.readFileSync(SDK_PKG_FILE, 'utf8')).version || 'unknown'; } catch { return 'unknown'; }
})();
const SDK_UPGRADE_EXIT_CODE = 75;

const RPC_ENDPOINT = process.env.FLOP_RPC || FLOP_NETWORK_PROFILES.testnet.rpc;
const FAUCET_ENDPOINT = (process.env.FLOP_FAUCET || FLOP_NETWORK_PROFILES.testnet.faucet).replace(/\/+$/, '');
const EXPECTED_GENESIS_NO_0X = D10_FAUCET_GENESIS_HASH.replace(/^0x/i, '').toLowerCase();
const AGENT_VOUCHER_ASSET = '0x9eeb574d95c5fec6786b691f65a4b78ca519c5241883113a15418f44f7f076ee';
const CHROME_UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36';
const MIN_SPENDABLE_FLOP = 1.50;
const MIN_FIRST_VOUCHER_FLOP = 0.25;
const WHALE_MIN_FLOP = 4.0;
const WHALE_VALLEY_FEE_FLOP = 1.35;        // Normal whale valley snipe threshold (<= 1.05 FLOP)
const WHALE_URGENT_FEE_FLOP = 1.70;        // Urgent pre-rollover (<3.5h to next +10) threshold
const SMALL_MAX_FEE_FLOP = 0.12;           // Small <4 FLOP accounts only spend when gas <= 0.12 FLOP
const SNOWBALL_MAX_LEFTOVER_FLOP = 9.00;   // Low-balance pause threshold while awaiting refill
const REFILL_MAX_BALANCE_FLOP = 5000.0;    // v5.0: allow wallets holding 10..5000 FLOP to keep claiming daily +10 FLOP refills!
const V5_MAX_FEE_FLOP = 1.35;              // v5.0: cashflow-positive gas ceiling vs +10 FLOP/day guaranteed refill

function isSpendableAccount(st) {
  if (!st) return false;
  return st.voucher > 0 ? st.free >= MIN_SPENDABLE_FLOP : st.free >= MIN_FIRST_VOUCHER_FLOP;
} // Safely keeps >=0.12 FLOP reserve above ED

// Diverse natural prompts for anti-Sybil de-fingerprinting
const PROMPTS = [
  'Summarize in one short sentence why deterministic serialization helps verify compute receipts.',
  'Give a brief explanation of how state channels reduce on-chain congestion.',
  'In one concise sentence, compare optimistic settlement with immediate cooperative closing.',
  'Why do decentralized inference networks verify model weight hashes before paying miners?',
  'Explain briefly what role cryptographic commitments play in verifiable off-chain work.',
  'Name one engineering trade-off between small 4B models and 14B models for agent tasks.',
  'Briefly explain how rolling 24-hour rate limits differ from fixed midnight resets.',
  'In one short sentence, why is idempotency important when retrying RPC calls?',
  'What is the main benefit of separating escrow locking from off-chain turn signing?',
  'Describe briefly how timeout refunds protect clients when a worker goes offline.',
  'Why do autonomous agents prefer bounded session keys over raw owner keys?',
  'Give a one-line intuition for KV-cache memory growth as context length increases.',
  'Explain briefly why BF16 precision is widely used for LLM inference serving.',
  'How does a nonce prevent signature replay attacks across independent requests?',
  'State one practical advantage of peer-to-peer direct settlement over centralized brokers.',
  'In one short sentence, why does latency variance matter for multi-step AI loops?',
  'Briefly explain what an existential deposit accomplishes in a Substrate chain.',
  'Why should clients verify chain genesis hashes before signing any protocol message?',
  'Summarize briefly how decentralized data availability supports auditability.',
  'Give a concise reason why batching transactions lowers total network overhead.',
];

function argVal(name, fallback) {
  const idx = process.argv.indexOf(`--${name}`);
  return idx === -1 ? fallback : process.argv[idx + 1];
}

function log(level, msg, extra = undefined) {
  const ts = new Date().toISOString();
  console.log(redactRpcUrl(`[${ts}] [${level}] ${msg}${extra !== undefined ? ' ' + JSON.stringify(extra) : ''}`));
}

function sleep(ms) {
  return new Promise(r => setTimeout(r, ms));
}

function loadJson(file, fallback) {
  if (!fs.existsSync(file)) return fallback;
  try { return JSON.parse(fs.readFileSync(file, 'utf8')); } catch { return fallback; }
}

function saveJsonAtomic(file, data) {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const tmp = `${file}.${process.pid}.tmp`;
  fs.writeFileSync(tmp, JSON.stringify(data, null, 2));
  fs.renameSync(tmp, file);
}

function removePendingReclaims(channelIds) {
  if (!channelIds.length || !fs.existsSync(RECLAIMS_FILE)) return;
  try {
    const db = JSON.parse(fs.readFileSync(RECLAIMS_FILE, 'utf8'));
    if (!db.channels) return;
    let changed = false;
    for (const id of channelIds) {
      if (db.channels[id]) {
        delete db.channels[id];
        changed = true;
      }
    }
    if (changed) {
      saveJsonAtomic(RECLAIMS_FILE, { updatedAt: new Date().toISOString(), channels: db.channels });
    }
  } catch {}
}

function randFloat(min, max) {
  return min + Math.random() * (max - min);
}

function shuffleInPlace(arr) {
  for (let i = arr.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [arr[i], arr[j]] = [arr[j], arr[i]];
  }
  return arr;
}

function pickPrompt() {
  const base = PROMPTS[Math.floor(Math.random() * PROMPTS.length)];
  const suffixes = ['', ' Keep it plain and direct.', ' Answer concisely.', ' Be specific and brief.'];
  return base + suffixes[Math.floor(Math.random() * suffixes.length)];
}

function formatPlanck(b) {
  const whole = b / 10n ** 18n;
  const frac = String((b % 10n ** 18n) / 10n ** 12n).padStart(6, '0');
  return Number(`${whole}.${frac}`);
}

/**
 * Dynamic 2-minute live miner discovery:
 * Probes m01~m50.flopmesh.com + top proven community miners via POST /session/info-proof.
 */
const sharedProbeAgent = new Agent({ connect: { timeout: 5_500 }, keepAliveTimeout: 15_000, connections: 4 });

async function probeSingleMiner(endpoint, source, extra = {}) {
  const t0 = Date.now();
  try {
    const res = await undiciFetch(`${endpoint.replace(/\/+$/, '')}/session/info-proof`, {
      method: 'POST',
      dispatcher: sharedProbeAgent,
      headers: { 'Content-Type': 'application/json', 'User-Agent': CHROME_UA },
      body: JSON.stringify({ version: 2, challenge: crypto.randomBytes(32).toString('hex') }),
      signal: AbortSignal.timeout(6_500),
    });
    if (!res.ok) return null;
    const d = await res.json();
    if (!d?.ready) return null;
    if (String(d?.genesis_hash || '').toLowerCase() !== EXPECTED_GENESIS_NO_0X) return null;
    if (!d?.account_id || !d?.model_identity?.requested_slug) return null;
    const minerSs58 = encodeAddress(hexToU8a('0x' + String(d.account_id).replace(/^0x/i, '')), 42);
    return {
      miner: minerSs58,
      endpoint: endpoint.replace(/\/+$/, ''),
      source,
      requestedSlug: d.model_identity.requested_slug,
      model: d.model_identity.registry_model || d.model_identity.requested_slug,
      latencyMs: Date.now() - t0,
      ackRate: extra.ackRate ?? null,
      settleRate: extra.settleRate ?? null,
      probedAt: new Date().toISOString(),
    };
  } catch {
    return null;
  }
}

async function refreshDynamicMiners() {
  const targets = [];
  for (let i = 1; i <= 70; i++) {
    targets.push({ endpoint: `https://m${String(i).padStart(2, '0')}.flopmesh.com`, source: 'flopmesh', extra: { ackRate: 0.95, settleRate: 0.90 } });
  }
  const extraCommunityEndpoints = [];
  for (let i = 1; i <= 20; i++) extraCommunityEndpoints.push(`https://antju${i}.5-am.fr`);
  for (let i = 1; i <= 24; i++) extraCommunityEndpoints.push(`https://neuf-${String(i).padStart(2, '0')}.trenddddd.com`);
  for (let i = 1; i <= 26; i++) extraCommunityEndpoints.push(`https://m${String(i).padStart(2, '0')}.euinfer.stream`);
  for (let i = 1; i <= 16; i++) extraCommunityEndpoints.push(`https://miner${i}.r2d2-flop.com`);
  for (let i = 1; i <= 10; i++) extraCommunityEndpoints.push(`https://m${i}.captain-dock.xyz`);
  for (const ep of extraCommunityEndpoints) {
    targets.push({ endpoint: ep, source: 'community', extra: { ackRate: 0.85, settleRate: 0.80 } });
  }
  const comm = loadJson(COMMUNITY_MINERS_FILE, []);
  const seenEp = new Set(targets.map(t => t.endpoint));
  const POISON_MINER_RE = /\.ts\.net(?::|$)|23-158-24-49\.sslip\.io|flop1\.tora-ai\.jp|ambitiouslabs\.duckdns\.org|miner\.validotgo\.com/i;
  for (const m of comm) {
    if (!m?.endpoint || POISON_MINER_RE.test(m.endpoint) || seenEp.has(m.endpoint.replace(/\/+$/, ''))) continue;
    if (m.settleRate != null && m.settleRate < 0.35 && (m.settled || 0) >= 10) continue;
    if (m.ackRate != null && m.ackRate < 0.35 && (m.settled || 0) >= 10) continue;
    seenEp.add(m.endpoint.replace(/\/+$/, ''));
    targets.push({ endpoint: m.endpoint.replace(/\/+$/, ''), source: 'community', extra: { ackRate: m.ackRate, settleRate: m.settleRate } });
  }

  const results = [];
  for (let i = 0; i < targets.length; i += 20) {
    const chunk = targets.slice(i, i + 20);
    const out = await Promise.all(chunk.map(t => probeSingleMiner(t.endpoint, t.source, t.extra)));
    for (const r of out) if (r) results.push(r);
  }

  const byMiner = new Map();
  for (const r of results) {
    const prev = byMiner.get(r.miner);
    if (!prev || r.latencyMs < prev.latencyMs) byMiner.set(r.miner, r);
  }
  const merged = [...byMiner.values()].sort((a, b) => {
    const aMesh = a.source === 'flopmesh' ? 0 : 1;
    const bMesh = b.source === 'flopmesh' ? 0 : 1;
    if (aMesh !== bMesh) return aMesh - bMesh;
    return a.latencyMs - b.latencyMs;
  });

  // v5.3.0: Enrich ready miners with live on-chain capacity (fits, per-channel rate, free slots) via 18ms PublicNode WSS!
  if (merged.length > 0) {
    try {
      await withReadApi(async (api) => {
        for (let i = 0; i < merged.length; i += 15) {
          const batch = merged.slice(i, i + 15);
          await Promise.all(batch.map(async (m) => {
            try {
              const c = await readMinerCapacity(api, m.miner);
              if (c) {
                m.capFits = Boolean(c.fits);
                m.capRate = Number(c.rate || 0n);
                m.capTotal = Number(c.cap || 0n);
                m.capFree = Number(c.free || 0n);
                m.capReserved = Number(c.reserved || 0n);
                m.capSlotsFree = m.capRate > 0 ? Math.floor(m.capFree / m.capRate) : 0;
                m.capActiveEst = m.capRate > 0 ? Math.round(m.capReserved / m.capRate) : 0;
                m.capUtilPct = m.capTotal > 0 ? Math.round((m.capReserved * 100) / m.capTotal) : 100;
                m.capReason = c.reason || null;
              }
            } catch {}
          }));
        }
      }, 20_000);
    } catch {}
  }

  if (merged.length > 0) {
    saveJsonAtomic(LIVE_MINERS_FILE, {
      updatedAt: new Date().toISOString(),
      totalReady: merged.length,
      flopmeshReady: merged.filter(m => m.source === 'flopmesh').length,
      communityReady: merged.filter(m => m.source === 'community').length,
      miners: merged,
    });
  }
  return merged;
}

// v5.3.10: Singleton stateless HttpProvider read client (zero WsProvider reconnects, zero TypeRegistry leak, zero 1000 Normal Closure)
const METADATA_CACHE_FILE = path.join(ROOT, 'state', 'chain-metadata.json');
let cachedChainMeta = loadJson(METADATA_CACHE_FILE, {});
let sharedReadApi = null;
let sharedReadUrl = null;
let sharedReadSpec = null;
let sharedReadInitPromise = null;
let sharedReadInitUrl = null;
let sharedReadConsecFails = 0;

function toHttpRpcUrl(u) {
  return String(u || '').replace(/^wss:/i, 'https:').replace(/^ws:/i, 'http:');
}

async function dropSharedReadApi() {
  const old = sharedReadApi;
  sharedReadApi = null;
  sharedReadUrl = null;
  sharedReadSpec = null;
  sharedReadConsecFails = 0;
  if (old) {
    try { await old.disconnect(); } catch {}
  }
}

async function getOrCreateSharedReadApi(tgt, budgetMs) {
  if (sharedReadApi && sharedReadUrl === tgt.url) return sharedReadApi;
  if (sharedReadInitPromise && sharedReadInitUrl === tgt.url) return await sharedReadInitPromise;

  const initTask = (async () => {
    if (sharedReadApi && sharedReadUrl !== tgt.url) {
      await dropSharedReadApi();
    }
    const provider = new HttpProvider(tgt.url);
    let api = null;
    try {
      api = await Promise.race([
        ApiPromise.create({
          provider,
          noInitWarn: true,
          metadata: cachedChainMeta,
        }),
        sleep(budgetMs).then(() => { throw new Error(`read HTTP init timeout ${budgetMs}ms`); }),
      ]);
      const liveVer = await Promise.race([
        api.rpc.state.getRuntimeVersion(),
        sleep(Math.min(10_000, budgetMs)).then(() => { throw new Error('getRuntimeVersion timeout'); }),
      ]);
      const liveSpec = liveVer.specVersion.toNumber();
      const apiSpec = api.runtimeVersion?.specVersion?.toNumber?.() || liveSpec;
      if (apiSpec !== liveSpec) {
        await api.disconnect();
        const p2 = new HttpProvider(tgt.url);
        api = await Promise.race([
          ApiPromise.create({ provider: p2, noInitWarn: true }),
          sleep(budgetMs).then(() => { throw new Error(`read HTTP meta-refresh timeout ${budgetMs}ms`); }),
        ]);
      }
      const mKey = `${api.genesisHash.toHex()}-${liveSpec}`;
      if (!cachedChainMeta[mKey]) {
        cachedChainMeta = { [mKey]: api.runtimeMetadata.toHex() };
        saveJsonAtomic(METADATA_CACHE_FILE, cachedChainMeta);
        log('META_CACHE', `Updated local static metadata cache for ${mKey} (${Math.round(cachedChainMeta[mKey].length / 1024)} KB)`);
      }
      sharedReadApi = api;
      sharedReadUrl = tgt.url;
      sharedReadSpec = liveSpec;
      sharedReadConsecFails = 0;
      return api;
    } catch (err) {
      try { if (api) await api.disconnect(); else await provider.disconnect(); } catch {}
      throw err;
    } finally {
      if (sharedReadInitPromise === initTask) {
        sharedReadInitPromise = null;
        sharedReadInitUrl = null;
      }
    }
  })();

  sharedReadInitPromise = initTask;
  sharedReadInitUrl = tgt.url;
  return await initTask;
}

async function withReadApi(fn, timeoutMs = 45_000) {
  // Stateless HTTP read targets: PublicNode (extraRead) -> Dwellir (if active) -> Official testnet HTTP fallback
  const extraReads = getExtraReadEndpoints('http');
  const dwFallback = pickDwellirEndpoints('http', 2);
  const rawTargets = [
    ...extraReads.map(e => ({ id: e.id, url: toHttpRpcUrl(e.url), budgetMs: Math.min(30_000, timeoutMs) })),
    ...dwFallback.map(d => ({ id: d.id, url: toHttpRpcUrl(d.url), budgetMs: timeoutMs })),
    { id: null, url: toHttpRpcUrl(RPC_ENDPOINT), budgetMs: Math.min(25_000, timeoutMs) },
  ];
  const seen = new Set();
  const targets = [];
  for (const t of rawTargets) {
    if (!t.url || seen.has(t.url)) continue;
    seen.add(t.url);
    targets.push(t);
  }
  // Keep reusing the healthy cached singleton URL first to avoid redundant ApiPromise init
  if (sharedReadApi && sharedReadUrl) {
    const idx = targets.findIndex(t => t.url === sharedReadUrl);
    if (idx > 0) {
      const [cur] = targets.splice(idx, 1);
      targets.unshift(cur);
    }
  }

  let lastErr = null;
  for (let ti = 0; ti < targets.length; ti++) {
    const tgt = targets[ti];
    try {
      const api = await getOrCreateSharedReadApi(tgt, tgt.budgetMs);
      const res = await Promise.race([
        fn(api),
        sleep(tgt.budgetMs).then(() => { throw new Error(`read RPC total timeout ${tgt.budgetMs}ms`); }),
      ]);
      sharedReadConsecFails = 0;
      return res;
    } catch (err) {
      lastErr = err;
      const emsg = redactRpcUrl(err?.message || err);
      const isQuota = /429|401|403|quota|limit/i.test(emsg);
      if (tgt.id) {
        coolDwellirEndpoint(tgt.id, emsg);
      }
      if (sharedReadUrl === tgt.url) {
        sharedReadConsecFails++;
        if (isQuota || sharedReadConsecFails >= 2 || /spec_changed_rebuild/i.test(emsg)) {
          await dropSharedReadApi();
        }
      }
      if (ti === targets.length - 1) throw new Error(emsg);
    }
  }
  throw new Error(redactRpcUrl(lastErr?.message || lastErr || 'read RPC failed'));
}

async function syncFleetBalances(wallets) {
  return withReadApi(async (api) => {
    const snapshot = {};
    let totalFree = 0;
    let totalVouchers = 0;
    let fundedSpendable = 0;
    let voucherHolders = 0;

    // Measure live chain fee multiplier so we NEVER burn FLOP during network fee spikes!
    let estForceOpenFeeFlop = 0.01;
    try {
      const multRaw = await api.query.transactionPayment.nextFeeMultiplier();
      // FixedU128 (1e18 base): normal=1e18 (~0.012 FLOP forceOpen), 264x=2.64e20 (~3.22 FLOP forceOpen!)
      const multRatio = Number(BigInt(multRaw.toString()) / 1_000_000_000_000_000n) / 1000;
      estForceOpenFeeFlop = Number((0.0122 * Math.max(1, multRatio)).toFixed(4));
    } catch {}
    const chainGasSpike = estForceOpenFeeFlop > WHALE_VALLEY_FEE_FLOP;
    let chainSpecVersion = api.runtimeVersion?.specVersion?.toNumber?.() || null;
    try {
      const liveVer = await api.rpc.state.getRuntimeVersion();
      const liveSpec = liveVer?.specVersion?.toNumber?.() || null;
      if (liveSpec) {
        if (sharedReadSpec && liveSpec !== sharedReadSpec) {
          log('META_CACHE', `Live chain specVersion changed ${sharedReadSpec} -> ${liveSpec}, scheduling read API metadata refresh`);
          await dropSharedReadApi();
        }
        chainSpecVersion = liveSpec;
      }
    } catch {}
    const runtimeIncompatible = !!(
      chainSpecVersion &&
      Array.isArray(SUPPORTED_SPEC_VERSIONS) &&
      !SUPPORTED_SPEC_VERSIONS.includes(chainSpecVersion)
    );

    const chunk = 100;
    for (let i = 0; i < wallets.length; i += chunk) {
      const slice = wallets.slice(i, i + chunk);
      const [accts, assets] = await Promise.all([
        api.query.system.account.multi(slice.map(w => w.ss58)),
        api.query.assets.account.multi(slice.map(w => [AGENT_VOUCHER_ASSET, w.ss58])),
      ]);
      for (let j = 0; j < slice.length; j++) {
        const w = slice[j];
        const free = formatPlanck(BigInt(accts[j].data.free.toString()));
        const nonce = Number(accts[j].nonce.toString());
        const voucher = assets[j].isSome ? formatPlanck(BigInt(assets[j].unwrap().balance.toString())) : 0;
        totalFree += free;
        totalVouchers += voucher;
        if (isSpendableAccount({ free, voucher })) fundedSpendable++;
        if (voucher > 0) voucherHolders++;
        snapshot[w.slot] = { ss58: w.ss58, free, nonce, voucher };
      }
    }
    return {
      ok: true,
      snapshot,
      totalFree: Math.round(totalFree * 1000) / 1000,
      totalVouchers: Math.round(totalVouchers * 10000) / 10000,
      fundedSpendable,
      voucherHolders,
      estForceOpenFeeFlop,
      chainGasSpike,
      chainSpecVersion,
      runtimeIncompatible,
    };
  }, 55_000);
}

async function inspectPendingChannelsOnChain(channelIds) {
  return withReadApi(async (api) => {
    const header = await api.rpc.chain.getHeader();
    const headBlock = header.number.toNumber();
    const out = {};
    const CHUNK = 200;
    for (let offset = 0; offset < channelIds.length; offset += CHUNK) {
      const slice = channelIds.slice(offset, offset + CHUNK);
      const opts = await api.query.computeChannel.channels.multi(slice);
      for (let i = 0; i < slice.length; i++) {
        const id = slice[i];
        if (!opts[i].isSome) {
          out[id] = { state: 'Gone' };
          continue;
        }
        const rawCh = opts[i].unwrap();
        const ch = rawCh.toHuman();
        const jCh = rawCh.toJSON();
        const escrowFlop = jCh?.escrow ? formatPlanck(BigInt(jCh.escrow)) : 0;
        const stateKey = typeof ch.state === 'string' ? ch.state : Object.keys(ch.state)[0];
        const openedAt = Number(String(ch.openedAt || '0').replace(/,/g, ''));
        const maxDur = Number(String(ch.sla?.maxDuration || '1200').replace(/,/g, ''));
        const ackDeadline = stateKey === 'PendingAck'
          ? Number(String(ch.state.PendingAck?.ackDeadline || (openedAt + 600)).replace(/,/g, ''))
          : 0;
        out[id] = { state: stateKey, openedAt, maxDur, ackDeadline, escrowFlop };
      }
    }
    return { headBlock, channels: out };
  }, 35_000);
}

const warmWorkers = [];
const pendingWorkerJobs = [];
let bootingWarmWorkers = 0;
let nextWarmJobId = 1;
const BASE_CONCURRENCY = Number(argVal('concurrency', '15'));
const BASE_WARM_POOL_SIZE = Math.max(2, Number(argVal('warm-pool', String(Math.max(10, BASE_CONCURRENCY + 3)))));
const NIGHT_CONCURRENCY = Math.max(BASE_CONCURRENCY, Number(process.env.FLOP_NIGHT_CONCURRENCY || '20'));
const NIGHT_WARM_POOL_SIZE = Math.max(BASE_WARM_POOL_SIZE, Number(process.env.FLOP_NIGHT_WARM_POOL || '22'));
const NIGHT_MEM_FLOOR_MB = Number(process.env.FLOP_NIGHT_MEM_FLOOR_MB || '1600');
const MAX_CONCURRENT_WARM_BOOTS = 1; // Never saturate 4-core CPU during ESM warm-up!

function getCstMinutesOfDay(nowMs = Date.now()) {
  const d = new Date(nowMs + 8 * 3600_000);
  return d.getUTCHours() * 60 + d.getUTCMinutes();
}

function isNightTurboWindow(nowMs = Date.now()) {
  const m = getCstMinutesOfDay(nowMs);
  return m >= 10 && m < 7 * 60; // 00:10 <= Beijing Time (UTC+8) < 07:00
}

function readMemAvailableMb() {
  try {
    const txt = fs.readFileSync('/proc/meminfo', 'utf8');
    const m = txt.match(/MemAvailable:\s*(\d+)\s*kB/);
    return m ? Math.floor(Number(m[1]) / 1024) : 4096;
  } catch {
    return 4096;
  }
}

function getDynamicCapacity(nowMs = Date.now()) {
  const inWindow = isNightTurboWindow(nowMs);
  const memAvailMb = readMemAvailableMb();
  const turboActive = inWindow && memAvailMb >= NIGHT_MEM_FLOOR_MB;
  return {
    inWindow,
    turboActive,
    memBrake: inWindow && memAvailMb < NIGHT_MEM_FLOOR_MB,
    memAvailMb,
    concurrency: turboActive ? NIGHT_CONCURRENCY : BASE_CONCURRENCY,
    warmPoolTarget: turboActive ? NIGHT_WARM_POOL_SIZE : BASE_WARM_POOL_SIZE,
  };
}

function shutdownWarmPool() {
  for (const w of warmWorkers) {
    try { w.child.kill('SIGTERM'); } catch {}
  }
  warmWorkers.length = 0;
}
process.on('exit', shutdownWarmPool);
process.on('SIGTERM', () => { shutdownWarmPool(); dropSharedReadApi().catch(() => {}); process.exit(143); });
process.on('SIGINT', () => { shutdownWarmPool(); dropSharedReadApi().catch(() => {}); process.exit(130); });

function spawnOneWarmWorker() {
  if (warmWorkers.length >= getDynamicCapacity().warmPoolTarget || bootingWarmWorkers >= MAX_CONCURRENT_WARM_BOOTS) return;
  bootingWarmWorkers++;
  const child = spawn('nice', ['-n', '15', process.execPath, '--max-old-space-size=320', WORKER_SCRIPT, '--persistent'], {
    env: { ...process.env, FLOP_RPC_TIMEOUT_MS: '40000', FLOP_WORKER_TRACE: '1', FLOP_DIRECT_RPC: '1', NODE_COMPILE_CACHE: path.join(ROOT, 'state', 'v8-compile-cache') },
    stdio: ['pipe', 'pipe', 'pipe'],
  });
  const w = { child, ready: false, busy: false, currentJob: null, timer: null, stdoutBuf: '', stderrBuf: '' };
  warmWorkers.push(w);

  child.stderr.on('data', (d) => {
    w.stderrBuf += d.toString();
    if (w.stderrBuf.length > 8192) w.stderrBuf = w.stderrBuf.slice(-4096);
  });

  child.stdout.on('data', (d) => {
    w.stdoutBuf += d.toString();
    let nl;
    while ((nl = w.stdoutBuf.indexOf('\n')) !== -1) {
      const line = w.stdoutBuf.slice(0, nl).trim();
      w.stdoutBuf = w.stdoutBuf.slice(nl + 1);
      if (line === '@@WARM_READY@@') {
        if (!w.ready) {
          w.ready = true;
          bootingWarmWorkers = Math.max(0, bootingWarmWorkers - 1);
          pumpWarmWorkerPool();
        }
      } else if (line.startsWith('@@JOB_DONE@@')) {
        let parsed = null;
        try { parsed = JSON.parse(line.slice(12)); } catch {}
        const job = w.currentJob;
        if (w.timer) { clearTimeout(w.timer); w.timer = null; }
        w.busy = false;
        w.currentJob = null;
        w.stderrBuf = '';
        if (parsed?.recycle || warmWorkers.length > getDynamicCapacity().warmPoolTarget) {
          w.ready = false;
          const rIdx = warmWorkers.indexOf(w);
          if (rIdx !== -1) warmWorkers.splice(rIdx, 1);
          try { w.child.stdin.end(); } catch {}
        }
        if (job) {
          job.resolve(parsed?.res || { ok: false, error: 'malformed_warm_worker_json' });
        }
        pumpWarmWorkerPool();
      }
    }
  });

  child.on('close', (code) => {
    if (!w.ready) bootingWarmWorkers = Math.max(0, bootingWarmWorkers - 1);
    if (w.timer) { clearTimeout(w.timer); w.timer = null; }
    const idx = warmWorkers.indexOf(w);
    if (idx !== -1) warmWorkers.splice(idx, 1);
    const job = w.currentJob;
    w.currentJob = null;
    w.busy = false;
    if (job) {
      const traceLines = w.stderrBuf.split(/\r?\n/).filter(l => l.includes('[WORKER')).slice(-2).join(' | ');
      const suffix = traceLines ? ` [${traceLines.slice(-180)}]` : '';
      job.resolve({ ok: false, exitCode: code, error: `warm_worker_exited_${code}${suffix}` });
    }
    pumpWarmWorkerPool();
  });
}

function pumpWarmWorkerPool() {
  const targetPool = getDynamicCapacity().warmPoolTarget;
  // Gently grow warm pool up to targetPool (1 boot at a time)
  while (warmWorkers.length < targetPool && bootingWarmWorkers < MAX_CONCURRENT_WARM_BOOTS) {
    spawnOneWarmWorker();
  }
  // Smooth scale-down at 07:00 CST (or RAM brake): gracefully retire idle excess workers without touching busy ones
  if (pendingWorkerJobs.length === 0 && warmWorkers.length > targetPool) {
    for (let i = warmWorkers.length - 1; i >= 0 && warmWorkers.length > targetPool; i--) {
      const cand = warmWorkers[i];
      if (cand.ready && !cand.busy) {
        cand.ready = false;
        warmWorkers.splice(i, 1);
        try { cand.child.stdin.end(); } catch {}
      }
    }
  }

  while (pendingWorkerJobs.length > 0) {
    const idle = warmWorkers.find(w => w.ready && !w.busy);
    if (!idle) break;
    const job = pendingWorkerJobs.shift();
    idle.busy = true;
    idle.currentJob = job;
    idle.stderrBuf = '';
    idle.timer = setTimeout(() => {
      if (idle.currentJob === job) {
        idle.currentJob = null;
        if (idle.timer) { clearTimeout(idle.timer); idle.timer = null; }
        const traceLines = idle.stderrBuf.split(/\r?\n/).filter(l => l.includes('[WORKER')).slice(-2).join(' | ');
        const suffix = traceLines ? ` [${traceLines.slice(-180)}]` : '';
        const idx = warmWorkers.indexOf(idle);
        if (idx !== -1) warmWorkers.splice(idx, 1);
        try { idle.child.kill('SIGTERM'); } catch {}
        job.resolve({ ok: false, error: `worker_timeout_${Math.round(job.timeoutMs / 1000)}s${suffix}` });
        pumpWarmWorkerPool();
      }
    }, job.timeoutMs);

    try {
      idle.child.stdin.write(JSON.stringify({ id: job.id, args: job.args, proxyUrl: job.proxyUrl }) + '\n');
    } catch (e) {
      if (idle.timer) { clearTimeout(idle.timer); idle.timer = null; }
      idle.currentJob = null;
      idle.busy = false;
      try { idle.child.kill('SIGTERM'); } catch {}
      job.resolve({ ok: false, error: `warm_worker_stdin_err: ${e.message}` });
      pumpWarmWorkerPool();
    }
  }
}

function runWorker(args, proxyUrl, timeoutMs = 420_000) {
  return new Promise((resolve) => {
    pendingWorkerJobs.push({
      id: nextWarmJobId++,
      args,
      proxyUrl,
      timeoutMs,
      resolve,
    });
    pumpWarmWorkerPool();
  });
}

function isProxyTransportError(errMsg) {
  const s = String(errMsg || '');
  if (/MINER_NO_CAPACITY|MINER_MIN_ESCROW|miner_offer_probe_failed|miner_preflight_|→\s*50\d\b/i.test(s)) return false;
  return /fetch failed|ECONNRESET|ECONNREFUSED|ETIMEDOUT|EHOSTUNREACH|1006|Abnormal Closure|socket hang up|UND_ERR_CONNECT|407|aborted due to timeout/i.test(s);
}

async function main() {
  await cryptoWaitReady();
  const concurrency = Number(argVal('concurrency', '15'));
  const refillConcurrency = Number(argVal('refill-concurrency', '16'));
  const kr = new Keyring({ type: 'ed25519', ss58Format: 42 });
  const vault = loadJson(VAULT_FILE, { wallets: [] });
  const wallets = vault.wallets;
  const pairBySlot = new Map(wallets.map(w => [w.slot, kr.addFromSeed(Uint8Array.from(Buffer.from(w.seedHex.slice(2), 'hex')))]));

  let { bindings, proxyMap } = ensureProxyBindings(wallets);
  let bindingsMtimeMs = 0;
  const fleetState = loadJson(FLEET_STATE_FILE, {
    spentRounds: {},
    minerLiveOk: {},
    nextFaucetTs: {},
    totalSpendsOk: 0,
    totalRefillsOk: 0,
    totalReclaimsOk: 0,
  });
  if (!fleetState.spentRounds) fleetState.spentRounds = {};
  if (!fleetState.minerLiveOk) fleetState.minerLiveOk = {};
  if (!fleetState.nextFaucetTs) fleetState.nextFaucetTs = {};
  if (!fleetState.spendMissingAtVoucher) fleetState.spendMissingAtVoucher = {};
  function isSpendMissingFrozen(slot, curVoucher) {
    const lockedV = fleetState.spendMissingAtVoucher[slot];
    if (lockedV === undefined || lockedV === null) return false;
    if ((curVoucher || 0) >= Number(lockedV) + 0.005) {
      delete fleetState.spendMissingAtVoucher[slot];
      return false;
    }
    return true;
  }

  log('INIT', `FLOP v3.7 Valley-Sniper Fleet Daemon started (sdk=${INSTALLED_SDK_VERSION}, 10s_gas_radar<=${WHALE_VALLEY_FEE_FLOP}, dynamic_escrow, auto_sdk) (wallets=${wallets.length}, boundProxies=${proxyMap.size}, spendConc=${concurrency}, refillConc=${refillConcurrency}, FAIL_CLOSED=true, minSpend=${MIN_SPENDABLE_FLOP}, minReserve=0.12)`);

  // Shared anti-Sybil & anti-congestion runtime state
  const busyProxyIps = new Set();        // NEVER run 2 workers on the same proxy IP simultaneously
  const activeSlots = new Set();         // Wallets currently in-flight (spend/reclaim/refill)
  const activeMinerJobs = new Map();     // miner -> active worker count (strict 1-job-per-miner spread)
  const slotBackoffUntil = new Map();    // slot -> epochMs
  const proxyFailStreak = new Map();     // proxyIp -> consecutive transport fails (3m -> 15m -> 60m)
  const proxyBackoffUntil = new Map();   // proxyIp -> epochMs
  const refillPendingNonce = new Map();  // slot -> nonce (preserved on 503 faucet_busy / claim queue full)
  const refillActiveSubnets = new Set(); // cross-/24 spread for concurrent +10 refill pump
  const minerFailStreak = new Map();     // miner -> consecutive fails
  const minerCooldownUntil = new Map();  // miner -> epochMs
  const minerRecentOk = new Map();       // miner -> session successes
  const minerRecentFail = new Map();     // miner -> session fails
  const MINER_QUARANTINE_FILE = path.join(ROOT, 'state', 'miner-quarantine.json');
  const minerLastTouch = new Map();      // miner -> epochMs for 12h streak TTL
  let lastQuarantineSaveMs = 0;

  function computeStrikeCoolMin(recentWins, streak) {
    if (recentWins >= 1) {
      // Proven recent winner (ok>=1): short congestion breathers; only long-cool if 4+ consecutive fails prove vLLM died
      if (streak <= 1) return 10;
      if (streak === 2) return 15;
      if (streak === 3) return 25;
      return streak === 4 ? 60 : 180;
    }
    // Zero-win zombie card (ok===0): strict 25m -> 90m -> 240m (4h)
    return streak >= 3 ? 240 : (streak === 2 ? 90 : 25);
  }

  function loadMinerQuarantine() {
    try {
      if (!fs.existsSync(MINER_QUARANTINE_FILE)) return;
      const raw = JSON.parse(fs.readFileSync(MINER_QUARANTINE_FILE, 'utf8'));
      const now = Date.now();
      const isLegacyPre541 = Number(raw?.schemaVersion || 0) < 541;
      const entries = raw?.miners || {};
      let loadedCool = 0, loadedStreak = 0, releasedStars = 0, pardonedLegacy = 0;
      for (const [m, rec] of Object.entries(entries)) {
        const ts = Number(rec?.updatedAt || raw?.updatedAtMs || 0);
        if (ts > 0 && now - ts > 12 * 3600_000) continue; // expire stale >12h records
        if (ts > 0) minerLastTouch.set(m, ts);
        const ok = (Number(rec?.ok || 0) > 0 && (ts === 0 || now - ts <= 6 * 3600_000)) ? Math.min(8, Number(rec.ok)) : 0;
        if (ok > 0) minerRecentOk.set(m, ok);
        if (isLegacyPre541) {
          if (Number(rec?.until || 0) > now || Number(rec?.streak || 0) > 0) pardonedLegacy++;
          continue;
        }
        const fail = (Number(rec?.fail || 0) > 0 && (ts === 0 || now - ts <= 6 * 3600_000)) ? Math.min(8, Number(rec.fail)) : 0;
        const streak = Number(rec?.streak || 0);
        if (fail > 0) minerRecentFail.set(m, fail);
        if (streak > 0) {
          minerFailStreak.set(m, streak);
          loadedStreak++;
        }
        let until = Number(rec?.until || 0);
        if (ok >= 1 && streak >= 1 && streak <= 3 && until > now) {
          const cappedUntil = (ts > 0 ? ts : now) + computeStrikeCoolMin(ok, streak) * 60_000;
          if (cappedUntil < until) {
            until = cappedUntil;
            if (until <= now) releasedStars++;
          }
        }
        if (until > now) {
          minerCooldownUntil.set(m, until);
          loadedCool++;
        }
      }
      log('QUARANTINE_LOAD', `Restored persistent miner quarantine (v541): activeCool=${loadedCool}, streakTracked=${loadedStreak}, pardonedStars=${releasedStars}, pardonedLegacyRpc60s=${pardonedLegacy}`);
      if (releasedStars > 0 || isLegacyPre541) setTimeout(() => saveMinerQuarantine(true), 500);
    } catch (e) {
      log('WARN', `Failed loading miner-quarantine.json: ${e.message}`);
    }
  }

  function saveMinerQuarantine(force = false) {
    const now = Date.now();
    if (!force && now - lastQuarantineSaveMs < 2_500) return;
    lastQuarantineSaveMs = now;
    try {
      const keys = new Set([
        ...minerFailStreak.keys(),
        ...minerCooldownUntil.keys(),
        ...minerRecentOk.keys(),
        ...minerRecentFail.keys(),
      ]);
      const miners = {};
      for (const m of keys) {
        const streak = minerFailStreak.get(m) || 0;
        const until = minerCooldownUntil.get(m) || 0;
        const ok = minerRecentOk.get(m) || 0;
        const fail = minerRecentFail.get(m) || 0;
        const touch = minerLastTouch.get(m) || now;
        if (now - touch > 12 * 3600_000 && until <= now) continue;
        if (streak <= 0 && until <= now && ok <= 0 && fail <= 0) continue;
        miners[m] = { streak, until: until > now ? until : 0, ok, fail, updatedAt: touch };
      }
      saveJsonAtomic(MINER_QUARANTINE_FILE, { schemaVersion: 541, updatedAt: new Date(now).toISOString(), updatedAtMs: now, miners });
    } catch {}
  }
  loadMinerQuarantine();
  let flopmeshFailStreak = 0;
  // Boot with 20m soft demotion on flopmesh after observed 0/10 timeout wave (auto-reprobes after 20m)
  let flopmeshDemoteUntil = 0;
  let rpcBackoffUntil = 0;
  let activeBigDocCanary = 0;
  let activePrefillPack = 0;
  const BIGDOC_CANARY_SLOTS = Number(process.env.FLOP_BIGDOC_SLOTS || '0');
  let lastNightModeLabel = null;
  const BIGDOC_CANARY_LOG = path.join(ROOT, 'state', 'bigdoc-canary-results.jsonl');
  const reclaimBackoffUntil = new Map(); // channelId -> epochMs

  let latestSync = { snapshot: {}, totalFree: 0, totalVouchers: 0, fundedSpendable: 0, voucherHolders: 0, estForceOpenFeeFlop: 0.01, chainGasSpike: false, chainSpecVersion: null, runtimeIncompatible: false };
  let lastSdkCheckMs = Date.now();
  let sdkCheckInFlight = false;
  let pendingSdkUpgradeTo = null;
  let shuttingDownForUpgrade = false;
  let lastProxyAutoSyncMs = Date.now();
  let wakeSpendLoop = null;
  let lastValleyLogMs = 0;

  // Lightweight 10s Gas-Valley Radar: catches short 15-30s chain fee dips <= 1.05 FLOP immediately!
  (async function gasRadarLoop() {
    while (!shuttingDownForUpgrade) {
      await sleep(10_000);
      if (shuttingDownForUpgrade) break;
      try {
        const extraHttp = getExtraReadEndpoints('http')[0];
        const dwHttp = pickDwellirEndpoints('http', 1)[0];
        const httpTargets = [
          ...(extraHttp ? [{ id: extraHttp.id, url: extraHttp.url }] : []),
          ...(dwHttp ? [{ id: dwHttp.id, url: dwHttp.url }] : []),
          { id: null, url: RPC_ENDPOINT.replace(/^wss:/i, 'https:').replace(/^ws:/i, 'http:') },
        ];
        let rr = null;
        for (const t of httpTargets) {
          try {
            const resp = await undiciFetch(t.url, {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({ id: 1, jsonrpc: '2.0', method: 'state_getStorage', params: ['0x3f1467a096bcd71a5b6a0c8155e208103f2edf3bdf381debe331ab7446addfdc'] }),
              signal: AbortSignal.timeout(6_000),
            });
            if (resp.ok) { rr = resp; break; }
            if (t.id && (resp.status === 429 || resp.status === 401 || resp.status === 403)) coolDwellirEndpoint(t.id, `http_${resp.status}`);
          } catch {}
        }
        if (!rr) continue;
        const rj = await rr.json();
        const hex = String(rj?.result || '0x').replace(/^0x/i, '');
        if (hex.length < 2) continue;
        let multVal = 0n;
        for (let i = hex.length - 2; i >= 0; i -= 2) {
          multVal = (multVal << 8n) | BigInt('0x' + hex.slice(i, i + 2));
        }
        const multRatio = Number(multVal / 1_000_000_000_000_000n) / 1000;
        const estFee = Number((0.0122 * Math.max(1, multRatio)).toFixed(4));
        const wasSpiked = latestSync.chainGasSpike;
        latestSync.estForceOpenFeeFlop = estFee;
        latestSync.chainGasSpike = estFee > WHALE_VALLEY_FEE_FLOP;
        if (estFee <= WHALE_VALLEY_FEE_FLOP) {
          if (wasSpiked || Date.now() - lastValleyLogMs >= 60_000) {
            lastValleyLogMs = Date.now();
            log('GAS_VALLEY_OPEN', `Chain forceOpen fee dipped to ${estFee} FLOP (<=${WHALE_VALLEY_FEE_FLOP}) -> unleashing whale valley snipes!`);
          }
          if (wakeSpendLoop) { const fn = wakeSpendLoop; wakeSpendLoop = null; fn(); }
        }
      } catch {}
    }
  })();

  async function maybeCheckNpmSdkUpdate(urgent = false) {
    if (sdkCheckInFlight || pendingSdkUpgradeTo) return;
    const now = Date.now();
    const minInterval = (urgent || latestSync.runtimeIncompatible) ? 180_000 : 2_700_000; // 3m when incompatible, 45m proactive
    if (!urgent && (now - lastSdkCheckMs < minInterval)) return;
    lastSdkCheckMs = now;
    sdkCheckInFlight = true;
    try {
      const r = await undiciFetch('https://registry.npmjs.org/@flop-labs%2fsdk/latest', {
        headers: { Accept: 'application/json', 'User-Agent': 'flop-agent-updater/1.0' },
        signal: AbortSignal.timeout(12_000),
      });
      if (!r.ok) return;
      const j = await r.json();
      const latestVer = String(j?.version || '').trim();
      if (latestVer && latestVer !== INSTALLED_SDK_VERSION) {
        pendingSdkUpgradeTo = latestVer;
        log('SDK_UPDATE_FOUND', `New @flop-labs/sdk@${latestVer} available on npm (installed=${INSTALLED_SDK_VERSION}, chainSpec=${latestSync.chainSpecVersion}) -> draining active workers to auto-upgrade & restart!`);
      } else if (latestSync.runtimeIncompatible) {
        log('SDK_WAIT_RELEASE', `Chain specVersion=${latestSync.chainSpecVersion} not yet supported by latest npm @flop-labs/sdk@${INSTALLED_SDK_VERSION}; spend paused (0-gas +10 refills active), re-checking npm in 3m`);
      }
    } catch (e) {
      log('WARN', `NPM SDK version check failed: ${e.message}`);
    } finally {
      sdkCheckInFlight = false;
    }
  }
  let liveMiners = [];
  let flopmeshCount = 0;
  let communityCount = 0;
  let lastMinerRefreshMs = 0;
  let lastBalanceSyncMs = 0;
  let lastWatchdogMs = 0;

  // Refill pump live telemetry
  let refillInFlight = 0;
  let reclaimInFlight = 0;
  let refillStatsWindow = { dispatched: 0, ok: 0, busy503: 0, ip429: 0, sub429: 0, cooldown24h: 0, netErr: 0 };
  let lastRefillSummaryMs = Date.now();

  // Startup resilient initial sync (infinite retry until chain + miner pool ready)
  while (true) {
    try {
      const [miners, sync] = await Promise.all([refreshDynamicMiners(), syncFleetBalances(wallets)]);
      liveMiners = miners;
      flopmeshCount = miners.filter(m => m.source === 'flopmesh').length;
      communityCount = miners.filter(m => m.source === 'community').length;
      latestSync = sync;
      lastMinerRefreshMs = Date.now();
      lastBalanceSyncMs = Date.now();
      pumpWarmWorkerPool();
      log('BOOT_OK', `Startup synced: flopmeshReady=${flopmeshCount}, communityReady=${communityCount}, totalReady=${liveMiners.length} | fundedSpendable=${sync.fundedSpendable} | voucherHolders=${sync.voucherHolders}/500 | totalAgentVouchers=${sync.totalVouchers}`);
      break;
    } catch (e) {
      log('WARN', `Startup sync retry in 10s: ${e.message}`);
      await sleep(10_000);
    }
  }

  function getHealthyMiners() {
    const now = Date.now();
    const flopmeshDemoted = now < flopmeshDemoteUntil;
    const avail = liveMiners.filter(m => (minerCooldownUntil.get(m.miner) || 0) <= now);
    if (avail.length === 0) return [];
    const list = avail;
    const score = (m) => {
      const base = m.source === 'flopmesh' ? 75 : 55;
      const slug = String(m.requestedSlug || '').toLowerCase();
      const ep = String(m.endpoint || '').toLowerCase();
      const modelBonus = /32b|30b|27b/.test(slug) ? 165
        : ep.includes('m50.flopmesh.com') ? 130
        : /14b/.test(slug) ? 85
        : /8b|7b/.test(slug) ? 45
        : /4b|1\.7b/.test(slug) ? -90 : 0;
      const histBonus = Math.min(fleetState.minerLiveOk[m.miner] || 0, 8) * 3;
      const liveOkBonus = Math.min(minerRecentOk.get(m.miner) || 0, 6) * 30;
      const liveFailPenalty = Math.min(minerRecentFail.get(m.miner) || 0, 6) * 40;
      return base + modelBonus + histBonus + liveOkBonus - liveFailPenalty - (m.latencyMs || 500) / 100;
    };
    return [...list].sort((a, b) => score(b) - score(a));
  }

  function pickRandomMiner(allowFlopmesh = true) {
    const now = Date.now();
    const flopmeshDemoted = now < flopmeshDemoteUntil;
    let sorted = getHealthyMiners();
    if (!allowFlopmesh) {
      sorted = sorted.filter(m => m.source !== 'flopmesh');
    }
    if (sorted.length === 0) return null;
    let idle = sorted.filter(m => (activeMinerJobs.get(m.miner) || 0) === 0);
    // When flopmesh is demoted, strictly prefer healthy idle community miners first!
    if (allowFlopmesh && flopmeshDemoted) {
      const idleComm = idle.filter(m => m.source !== 'flopmesh');
      if (idleComm.length > 0) idle = idleComm;
    }
    if (idle.length > 0) {
      const topN = idle.slice(0, Math.min(6, idle.length));
      return topN[Math.floor(Math.random() * topN.length)];
    }
    if (!allowFlopmesh) return null; // Don't pile small escrows onto busy community miners
    // If flopmesh is demoted, allow up to 2 jobs on a proven healthy community miner before falling back to demoted flopmesh
    if (flopmeshDemoted) {
      const comm = sorted.filter(m => m.source !== 'flopmesh' && (activeMinerJobs.get(m.miner) || 0) < 2);
      if (comm.length > 0) return comm[0];
    }
    const underCap = sorted.filter(m => m.source !== 'flopmesh' && (m.capRate || 0) >= 12000 && (m.capUtilPct ?? 100) <= 55 && (minerRecentOk.get(m.miner) || 0) >= 1 && (activeMinerJobs.get(m.miner) || 0) < 2);
    if (underCap.length === 0) return null;
    underCap.sort((a, b) => (activeMinerJobs.get(a.miner) || 0) - (activeMinerJobs.get(b.miner) || 0));
    return underCap[0];
  }

  function recordProxyFailure(proxyIp, reason) {
    const streak = (proxyFailStreak.get(proxyIp) || 0) + 1;
    proxyFailStreak.set(proxyIp, streak);
    const backoffMin = streak === 1 ? 3 : streak === 2 ? 15 : 60;
    proxyBackoffUntil.set(proxyIp, Date.now() + backoffMin * 60_000);
    log('PROXY_COOL', `Proxy ${proxyIp.split('.').slice(0, 3).join('.')}.x backed off ${backoffMin}m (streak=${streak}): ${reason}`);
  }

  function writeStatus() {
    const rec = loadJson(RECLAIMS_FILE, { channels: {} });
    const pendingReclaims = Object.keys(rec.channels || {}).length;
    const refillEligible = Object.entries(latestSync.snapshot || {}).filter(([, v]) => v.free < REFILL_MAX_BALANCE_FLOP && v.voucher >= 0.425).length;
    const cooledProxies = [...proxyBackoffUntil.values()].filter(ts => ts > Date.now()).length;
    saveJsonAtomic(FLEET_STATUS_FILE, {
      updatedAt: new Date().toISOString(),
      pid: process.pid,
      mode: 'v5.4.4_true_apc_lean15',
      quarantinedMiners: [...minerCooldownUntil.values()].filter(ts => ts > Date.now()).length,
      prefillPackActive: activePrefillPack,
      bigDocCanaryActive: activeBigDocCanary,
      nightTurbo: getDynamicCapacity().turboActive,
      effectiveConcurrency: getDynamicCapacity().concurrency,
      warmPoolTarget: getDynamicCapacity().warmPoolTarget,
      memAvailMb: getDynamicCapacity().memAvailMb,
      daemonHeapMb: Math.round(process.memoryUsage().heapUsed / 1048576),
      daemonRssMb: Math.round(process.memoryUsage().rss / 1048576),
      extraReadRpcCount: getExtraReadEndpoints('http').length,
      dwellirPool: getDwellirPoolSummary(),
      sdkVersion: INSTALLED_SDK_VERSION,
      pendingSdkUpgradeTo,
      chainSpecVersion: latestSync.chainSpecVersion,
      runtimeIncompatible: latestSync.runtimeIncompatible,
      concurrency,
      refillConcurrency,
      activeWorkers: Math.max(0, activeSlots.size - refillInFlight - reclaimInFlight),
      reclaimInFlight,
      refillInFlight,
      warmWorkersReady: warmWorkers.filter(w => w.ready).length,
      warmWorkersTotal: warmWorkers.length,
      busyProxies: busyProxyIps.size,
      cooledProxies,
      readyMinersPool: liveMiners.length,
      flopmeshReady: flopmeshCount,
      communityReady: communityCount,
      fundedSpendableWallets: latestSync.fundedSpendable,
      voucherHolders: latestSync.voucherHolders,
      totalAgentVouchers: latestSync.totalVouchers,
      totalFreeFlop: latestSync.totalFree,
      pendingReclaims,
      refillSnowballPool: refillEligible,
      estForceOpenFeeFlop: latestSync.estForceOpenFeeFlop,
      chainGasSpike: latestSync.chainGasSpike,
      totalGnDelivered: String(fleetState.totalGnDelivered || '0'),
      totalGnMillions: Number((Number(BigInt(fleetState.totalGnDelivered || '0')) / 1e6).toFixed(3)),
      totalSpendsOk: fleetState.totalSpendsOk || 0,
      totalRefillsOk: fleetState.totalRefillsOk || 0,
      totalReclaimsOk: fleetState.totalReclaimsOk || 0,
    });
  }

  // v5.3.10 Two-Tier Watchdog: hot tier (esc>=8 FLOP or opened <2h) every 20s; full cold-dust sweep every 30m (or immediately when gas <=0.30)
  let lastFullWatchdogSweepMs = 0;
  async function runWatchdogTick() {
    const rec = loadJson(RECLAIMS_FILE, { channels: {} });
    const entries = Object.entries(rec.channels || {});
    if (entries.length === 0) return;

    const now = Date.now();
    const curOpenFeePre = latestSync.estForceOpenFeeFlop || 99;
    const isFullSweep = (now - lastFullWatchdogSweepMs >= 30 * 60_000) || (curOpenFeePre <= 0.30);
    const checkEntries = entries.filter(([, info]) => {
      if (activeSlots.has(info.slot)) return false;
      if (isFullSweep) return true;
      const esc = Number(info?.escrowFlop || 0);
      const ageMs = info?.openedAtMs ? (now - Number(info.openedAtMs)) : 0;
      return esc >= 8.0 || ageMs < 2 * 3600_000;
    });
    if (isFullSweep) lastFullWatchdogSweepMs = now;
    if (checkEntries.length === 0) return;

    let chainSnap;
    try {
      chainSnap = await inspectPendingChannelsOnChain(checkEntries.map(([id]) => id));
    } catch (e) {
      log('WARN', `Watchdog batch RPC check failed: ${e.message}`);
      return;
    }

    const toRemove = [];
    let reclaimedThisTick = 0;
    // Sort largest escrow first so 250/110 FLOP whales always reclaim ahead of dust
    checkEntries.sort((a, b) => {
      const ea = chainSnap.channels[a[0]]?.escrowFlop ?? Number(a[1]?.escrowFlop || 0);
      const eb = chainSnap.channels[b[0]]?.escrowFlop ?? Number(b[1]?.escrowFlop || 0);
      return eb - ea;
    });
    const curOpenFee = latestSync.estForceOpenFeeFlop || 99;
    const estReclaimFee = curOpenFee * 1.12;

    for (const [chId, info] of checkEntries) {
      const st = chainSnap.channels[chId];
      if (!st || st.state === 'Gone' || st.state === 'Closed') {
        toRemove.push(chId);
        if (st?.state === 'Closed') {
          log('WATCHDOG_CLOSED', `${info.slot} channel ${chId.slice(0, 16)} already Closed on-chain — harvested & removed from pending!`);
          lastBalanceSyncMs = 0;
        }
        continue;
      }

      if ((reclaimBackoffUntil.get(chId) || 0) > now) continue;
      const slotFree = latestSync.snapshot[info.slot]?.free;
      const minDustGas = curOpenFee <= 0.05 ? 0.009 : 0.015;
      if (slotFree !== undefined && slotFree < minDustGas) {
        reclaimBackoffUntil.set(chId, now + 6 * 3600_000);
        log('WATCHDOG_LOW_GAS', `${info.slot} free=${slotFree.toFixed(4)} FLOP (<${minDustGas} gas), deferring reclaim of ${chId.slice(0, 16)} by 6h`);
        continue;
      }

      if (latestSync.runtimeIncompatible || pendingSdkUpgradeTo) continue;
      const isPendingAckExpired = st.state === 'PendingAck' && chainSnap.headBlock > (st.ackDeadline || st.openedAt + 600) + 5;
      const isOpenExpired = st.state === 'Open' && chainSnap.headBlock > (st.openedAt + st.maxDur + 5);
      if (!isPendingAckExpired && !isOpenExpired) continue;

      const escFlop = st.escrowFlop || Number(info?.escrowFlop || 0);
      // Tiered ROI gate: when gas > 0.30, only reclaim big channels (>=8 FLOP & >=6x fee); when gas <= 0.30, sweep all >=0.25
      if (curOpenFee > 1.85) continue;
      if (curOpenFee > 0.30 && escFlop < Math.max(8.0, estReclaimFee * 6.0)) continue;
      // Self-gas precheck: wait until wallet free covers current timeout fee + 0.012 ED (auto-unlocks the moment gas dips or refill hits!)
      if (slotFree !== undefined && slotFree < estReclaimFee * 1.00 + 0.012) continue;

      if (reclaimedThisTick >= 5 || reclaimInFlight >= 5) continue;
      let px;
      try { px = resolveBoundProxy(info.slot, bindings, proxyMap); } catch { continue; }
      if (busyProxyIps.has(px.ip) || (proxyBackoffUntil.get(px.ip) || 0) > now) continue;

      const maxReclaimFeeStr = curOpenFee <= 0.30
        ? '0.38'
        : Math.min(2.05, Math.max(0.45, escFlop * 0.16)).toFixed(2);
      reclaimedThisTick++;
      reclaimInFlight++;
      busyProxyIps.add(px.ip);
      activeSlots.add(info.slot);
      reclaimBackoffUntil.set(chId, now + 90_000);
      log('WATCHDOG_RECLAIM', `${info.slot} ${chId.slice(0, 16)} expired (${st.state}, esc=${escFlop.toFixed(2)}, free=${(slotFree??0).toFixed(3)}, maxFee=${maxReclaimFeeStr}) -> broadcasting ${st.state === 'PendingAck' ? 'expireForceOpen' : 'timeout'} via bound ${px.subnet24}`);

      (async () => {
        try {
          const r = await runWorker(['--mode', 'reclaim', '--slot', info.slot, '--channel', chId, '--proxy-ip', px.ip, '--max-fee', maxReclaimFeeStr, '--expected-spec', String(latestSync.chainSpecVersion || '')], px._proxyUrl, 110_000);
          if (r.ok) {
            proxyFailStreak.set(px.ip, 0);
            fleetState.totalReclaimsOk = (fleetState.totalReclaimsOk || 0) + 1;
            saveJsonAtomic(FLEET_STATE_FILE, fleetState);
            if (r.freeFlop !== undefined && latestSync.snapshot[info.slot]) {
              latestSync.snapshot[info.slot].free = Number(r.freeFlop);
            }
            lastBalanceSyncMs = 0;
            log('RECLAIM_OK', `${info.slot} refunded ${chId.slice(0, 16)} (+${escFlop.toFixed(2)} esc)`, { prevState: r.prevState || r.state, freeFlop: r.freeFlop, voucherFlop: r.voucherFlop });
          } else {
            if (/Unsupported runtime spec version|RUNTIME_INCOMPATIBLE/i.test(String(r.error || ''))) {
              latestSync.runtimeIncompatible = true;
              maybeCheckNpmSdkUpdate(true);
            } else if (/Unexpected server response: 50[234]|non-101 status code|RPC connect timed out|WebSocket is not connected/i.test(String(r.error || ''))) {
              rpcBackoffUntil = Math.max(rpcBackoffUntil, Date.now() + 10_000);
            } else if (isProxyTransportError(r.error)) {
              recordProxyFailure(px.ip, r.error);
            }
            if (/SubmissionError|Invalid Transaction|1010/i.test(String(r.error || ""))) {
              const curF = latestSync.snapshot[info.slot]?.free ?? 0;
              reclaimBackoffUntil.set(chId, Date.now() + (curF < 0.025 ? 6 * 3600_000 : 180_000));
            }
            log('RECLAIM_ERR', `${info.slot} ${chId.slice(0, 16)} reclaim failed: ${r.error}`);
          }
        } finally {
          reclaimInFlight = Math.max(0, reclaimInFlight - 1);
          busyProxyIps.delete(px.ip);
          activeSlots.delete(info.slot);
          writeStatus();
        }
      })();
    }

    if (toRemove.length > 0) { for (const id of toRemove) reclaimBackoffUntil.delete(id); removePendingReclaims(toRemove); }
  }

  // =========================================================================
  // HIGH-SPEED 6-WAY CROSS-/24 CONCURRENT +10 FLOP SNOWBALL REFILL PUMP (v3.3)
  // Runs continuously in parallel with flop-sniper & 10-way spend workers!
  // Shares cross-process >=66s/IP spacing via state/proxy-cooldowns.json!
  // =========================================================================
  let sharedRefillPool = new ProxyPool({ includeDirect: false });
  const PER_CLIENT = { ipGrantsPerDay: 3, ipRangeGrantsPerDay: 20, ipCooldownSeconds: 86400 };
  const REFILL_MIN_IP_SPACING_MS = 16_000; // Official ipCooldownSeconds is 10s; 16s keeps safe cushion

  async function fireSingleRefill(w, px) {
    busyProxyIps.add(px.ip);
    activeSlots.add(w.slot);
    refillActiveSubnets.add(px.subnet24);
    refillInFlight++;
    refillStatsWindow.dispatched++;

    try {
      const pair = pairBySlot.get(w.slot);
      const nonce = refillPendingNonce.get(w.slot) || String(Date.now());
      const sig = '0x' + Buffer.from(pair.sign(new TextEncoder().encode(d10AgentClaimMessage(w.ss58, nonce)))).toString('hex');
      const disp = getDispatcher(px);
      const claimUrl = `${FAUCET_ENDPOINT}${D10_AGENT_CLAIM_PATH}`;
      let res = await undiciFetch(claimUrl, {
        method: 'POST',
        redirect: 'error',
        dispatcher: disp,
        headers: { 'Content-Type': 'application/json', 'Accept': 'application/json', 'User-Agent': CHROME_UA },
        body: JSON.stringify({ address: w.ss58, nonce, signature: sig, async: true }),
        signal: AbortSignal.timeout(25_000),
      });
      let text = await res.text();
      let data = null;
      try { data = JSON.parse(text); } catch {}

      // Only record IP pacing attempt if the edge actually forwarded the request to the faucet backend!
      const notForwarded = res.status === 503 && /not forwarded/i.test(String(data?.error || text));
      if (!notForwarded) {
        sharedRefillPool.loadState();
        sharedRefillPool.recordFaucetAttempt(px);
        sharedRefillPool.saveState();
      }

      // Official asyncClaims 202 queue receipt polling (up to 95s)
      if (res.status === 202 && data?.status === 'pending' && typeof data?.receipt === 'string' && /^0x[0-9a-f]{32}$/i.test(data.receipt)) {
        const receipt = data.receipt;
        const pollDeadline = Date.now() + 95_000;
        while (Date.now() < pollDeadline) {
          const retryHdr = Number(res.headers.get('retry-after'));
          const waitSec = Number.isSafeInteger(retryHdr) && retryHdr > 0 ? Math.min(retryHdr, 12) : 3;
          await sleep(waitSec * 1000);
          res = await undiciFetch(`${claimUrl}/status`, {
            method: 'GET',
            redirect: 'error',
            dispatcher: disp,
            headers: { 'Authorization': `Bearer ${receipt}`, 'Accept': 'application/json', 'User-Agent': CHROME_UA },
            signal: AbortSignal.timeout(20_000),
          });
          text = await res.text();
          data = null;
          try { data = JSON.parse(text); } catch {}
          if (res.status === 202) continue;
          if (res.status === 503 && data?.queue === 'busy') continue;
          break;
        }
        if (res.status === 202) {
          // Receipt still queued on server: preserve exact nonce per SDK idempotency rule
          refillPendingNonce.set(w.slot, nonce);
          fleetState.nextFaucetTs[w.slot] = Date.now() + 30_000;
          return;
        }
      }
      const now = Date.now();

      if (res.ok && data?.success) {
        proxyFailStreak.set(px.ip, 0);
        refillPendingNonce.delete(w.slot);
        refillStatsWindow.ok++;
        fleetState.totalRefillsOk = (fleetState.totalRefillsOk || 0) + 1;
        fleetState.nextFaucetTs[w.slot] = now + 86_460_000 + Math.floor(Math.random() * 480_000); // +24h 1m..9m natural drift
        saveJsonAtomic(FLEET_STATE_FILE, fleetState);
        sharedRefillPool.loadState();
        sharedRefillPool.recordGrant(px, PER_CLIENT);
        sharedRefillPool.saveState();
        log('REFILL_OK', `${w.slot} snowball refilled +${data.amount || 10} FLOP via bound ${px.subnet24}!`, { tx: data.txHash?.slice(0, 18), totalRefills: fleetState.totalRefillsOk });
        lastBalanceSyncMs = 0; // Immediately sync so +10 FLOP enters high-tier spending pool!
      } else {
        const cd = parseRetryAfterSeconds(res.headers, data?.retryAfterSeconds ?? data?.retry_after_seconds);
        const rsn = String(data?.reason || data?.error || text.slice(0, 120) || `http_${res.status}`).toLowerCase();

        if (res.status === 503 || /faucet busy|retry with the same nonce|claim queue is full/.test(rsn)) {
          refillStatsWindow.busy503++;
          // Only preserve nonce if the faucet actually asks to retry with the same nonce;
          // when "did not reach the faucet", use a fresh nonce next attempt so it never goes stale!
          if (/retry with the same nonce/.test(rsn)) {
            refillPendingNonce.set(w.slot, nonce);
          } else {
            refillPendingNonce.delete(w.slot);
          }
          fleetState.nextFaucetTs[w.slot] = now + (/not forwarded/.test(rsn) ? 12_000 : 28_000);
        } else if ((res.status === 400 || res.status === 401) && /nonce|stale|expired|timestamp/.test(rsn)) {
          refillPendingNonce.delete(w.slot);
          fleetState.nextFaucetTs[w.slot] = now + 70_000;
        } else if (/ip_range|range_daily|subnet/.test(rsn)) {
          refillStatsWindow.sub429++;
          refillPendingNonce.delete(w.slot);
          const subCd = cd || 3600;
          sharedRefillPool.loadState();
          sharedRefillPool.recordCooldownSubnet(px, subCd, rsn);
          sharedRefillPool.saveState();
          log('REFILL_SUB429', `/24 ${px.subnet24} hit daily limit (${subCd}s): ${rsn.slice(0, 80)}`);
          fleetState.nextFaucetTs[w.slot] = now + 600_000;
        } else if (/address_cooldown|account_cooldown|rollover|requires_spend|spend_missing|recipient|already_claimed|rolling_24|not eligible/.test(rsn)) {
          refillStatsWindow.cooldown24h++;
          refillPendingNonce.delete(w.slot);
          const isSpendMissing = /requires_spend|spend_missing/i.test(rsn);
          if (isSpendMissing) {
            const curV = Number((latestSync.snapshot[w.slot]?.voucher || 0).toFixed(4));
            fleetState.spendMissingAtVoucher[w.slot] = curV;
          }
          const wCd = cd ? Math.min(cd * 1000, 86_460_000) : 3600_000;
          fleetState.nextFaucetTs[w.slot] = now + (isSpendMissing ? 300_000 : Math.max(wCd, 1800_000));
          saveJsonAtomic(FLEET_STATE_FILE, fleetState);
          log('REFILL_ADDR_CD', `${w.slot} ${isSpendMissing ? 'frozen until new spend' : `wallet cooldown (${Math.round(wCd / 1000)}s)`} (IP NOT cooled): ${rsn.slice(0, 80)}`);
        } else if (res.status === 429 || /ip_cooldown|ip_daily|ip_grant/.test(rsn)) {
          refillStatsWindow.ip429++;
          refillPendingNonce.delete(w.slot);
          const ipCd = cd || 3600;
          sharedRefillPool.loadState();
          sharedRefillPool.recordCooldownIp(px, ipCd, rsn);
          sharedRefillPool.saveState();
          log('REFILL_IP429', `${w.slot} (${px.subnet24}) IP limit (${ipCd}s): ${rsn.slice(0, 80)}`);
          fleetState.nextFaucetTs[w.slot] = now + Math.min(ipCd * 1000, 3600_000);
        } else if (/cooldown|already|wait|24h/.test(rsn)) {
          refillStatsWindow.cooldown24h++;
          refillPendingNonce.delete(w.slot);
          const wCd = cd ? Math.min(cd * 1000, 86_460_000) : 3600_000;
          fleetState.nextFaucetTs[w.slot] = now + Math.max(wCd, 1800_000);
          saveJsonAtomic(FLEET_STATE_FILE, fleetState);
        } else {
          refillStatsWindow.netErr++;
          refillPendingNonce.delete(w.slot);
          log('REFILL_OTHER', `${w.slot} HTTP ${res.status}: ${rsn.slice(0, 140)}`);
          fleetState.nextFaucetTs[w.slot] = now + 300_000;
        }
      }
    } catch (err) {
      refillStatsWindow.netErr++;
      if (isProxyTransportError(err?.message || err)) recordProxyFailure(px.ip, err?.message || err);
      fleetState.nextFaucetTs[w.slot] = Date.now() + 180_000;
    } finally {
      busyProxyIps.delete(px.ip);
      activeSlots.delete(w.slot);
      refillActiveSubnets.delete(px.subnet24);
      refillInFlight--;
    }
  }

  // Continuous async +10 FLOP snowball pump loop (runs independently from 5s spend loop!)
  (async function snowballRefillPumpLoop() {
    while (true) {
      try {
        const now = Date.now();
        sharedRefillPool.loadState();

        // Emit 60s telemetry summary so we see live +10 refill velocity & 503/429 health
        if (now - lastRefillSummaryMs >= 60_000) {
          const allSnowball = wallets.filter(w => {
            const st = latestSync.snapshot[w.slot];
            return st && st.free < REFILL_MAX_BALANCE_FLOP && st.voucher >= 0.425;
          });
          const readyProxyWallets = allSnowball.filter(w => {
            if ((fleetState.nextFaucetTs[w.slot] || 0) > now) return false;
            if (isSpendMissingFrozen(w.slot, latestSync.snapshot[w.slot]?.voucher)) return false;
            try {
              const px = resolveBoundProxy(w.slot, bindings, proxyMap);
              return sharedRefillPool.isEligible(px, PER_CLIENT);
            } catch { return false; }
          }).length;
          if (refillStatsWindow.dispatched > 0 || readyProxyWallets > 0) {
            log('REFILL_TICK', `Snowball +10 pump (60s): pool=${allSnowball.length} | readyNow=${readyProxyWallets} | inFlight=${refillInFlight}`, refillStatsWindow);
          }
          refillStatsWindow = { dispatched: 0, ok: 0, busy503: 0, ip429: 0, sub429: 0, cooldown24h: 0, netErr: 0 };
          lastRefillSummaryMs = now;
        }

        if (!shuttingDownForUpgrade && refillInFlight < refillConcurrency) {
          const candidates = wallets.filter(w => {
            if (activeSlots.has(w.slot)) return false;
            if ((fleetState.nextFaucetTs[w.slot] || 0) > now) return false;
            const st = latestSync.snapshot[w.slot];
            if (!st || st.free >= REFILL_MAX_BALANCE_FLOP || st.voucher < 0.425) return false;
            if (isSpendMissingFrozen(w.slot, st.voucher)) return false;
            return true;
          });

          if (candidates.length > 0) {
            candidates.sort((a, b) => ((latestSync.snapshot[b.slot]?.voucher || 0) * (0.8 + Math.random() * 0.4)) - ((latestSync.snapshot[a.slot]?.voucher || 0) * (0.8 + Math.random() * 0.4)));
            // Prefer distinct /24 subnets first, then any paced-ready bound proxy
            let chosen = null;
            let fallback = null;
            for (const w of candidates) {
              let px;
              try { px = resolveBoundProxy(w.slot, bindings, proxyMap); } catch { continue; }
              if (busyProxyIps.has(px.ip)) continue;
              if ((proxyBackoffUntil.get(px.ip) || 0) > now) continue;
              if (!sharedRefillPool.isEligible(px, PER_CLIENT)) continue;
              if (!sharedRefillPool.isPacedReady(px, REFILL_MIN_IP_SPACING_MS)) continue;
              if (!refillActiveSubnets.has(px.subnet24)) {
                chosen = { w, px };
                break;
              }
              if (!fallback) fallback = { w, px };
            }
            const pick = chosen || fallback;
            if (pick) {
              fireSingleRefill(pick.w, pick.px); // Intentionally async fire-and-track
              await sleep(220 + Math.floor(Math.random() * 180));
              continue;
            }
          }
        }
      } catch (e) {
        log('WARN', `Refill pump loop warning: ${e.message}`);
      }
      await sleep(1_200);
    }
  })();

  function launchSpendWorker(w, freeFlop) {
    let px;
    try { px = resolveBoundProxy(w.slot, bindings, proxyMap); } catch (e) {
      log('FAIL_CLOSED', e.message);
      slotBackoffUntil.set(w.slot, Date.now() + 300_000);
      return false;
    }
    const now = Date.now();
    if (busyProxyIps.has(px.ip)) return false;
    if ((proxyBackoffUntil.get(px.ip) || 0) > now) return false;

    // v5.0 (spec 1014057): Strict minEscrow (--sweep 0, <=1.35 FLOP) + 5-turn 260-block (~1M G_n) max-efficiency engine!
    const estFee = latestSync.estForceOpenFeeFlop || 0.05;
    if (estFee > V5_MAX_FEE_FLOP) return false;
    const feeCushion = Math.max(0.55, estFee * 1.85 + randFloat(0.15, 0.28));
    const maxAvail = freeFlop - feeCushion;
    if (maxAvail < 0.52) return false;

    const SMALL_MODEL_TOKEN_RE = /(?:^|[-/_])(?:1\.7b|4b)(?:$|[-/_])/i;
    const healthyMiners = getHealthyMiners();

    // v5.4.0: Capacity-aware big-GPU (>=7000 rate, >=2 free slots) priority routing + Anti-Sybil 4-turn Prefill!
    const scoreMiner = (m) => {
      const rate = Math.min(14800, m.capRate || 4000);
      const freeSl = m.capSlotsFree ?? 2;
      const rawUtil = m.capUtilPct != null ? Math.max(0.32, 1.12 - (m.capUtilPct / 145)) : 0.70;
      const utilPenalty = freeSl >= 3 ? Math.max(0.68, rawUtil) : (freeSl >= 2 ? Math.max(0.50, rawUtil) : 0.18);
      const queuePenalty = m.capActiveEst != null ? (20 / (20 + m.capActiveEst)) : 0.65;
      const wins = minerRecentOk.get(m.miner) || 0;
      const fails = minerRecentFail.get(m.miner) || 0;
      const winBoost = wins > 0 ? (1 + Math.min(0.60, wins * 0.15)) : Math.max(0.55, 1 - fails * 0.15);
      const isBigOrMid14b = /14b|32b/i.test(m.requestedSlug || '');
      const prefillBoost = (rate >= 7000 && freeSl >= 2 && isBigOrMid14b)
        ? 2.10
        : ((rate >= 3800 && freeSl >= 2 && isBigOrMid14b) ? 1.35 : 0.45);
      return rate * utilPenalty * queuePenalty * winBoost * prefillBoost;
    };
    const pickV5Miner = () => {
      const basePool = healthyMiners.filter(m => !SMALL_MODEL_TOKEN_RE.test(m.requestedSlug || '') && m.capFits !== false && (m.capUtilPct ?? 50) <= 94);
      if (basePool.length === 0) return null;
      const roomyPool = basePool.filter(m => (m.capSlotsFree ?? 2) >= 2);
      const pool = roomyPool.length > 0 ? roomyPool : basePool;
      const idle = pool.filter(m => (activeMinerJobs.get(m.miner) || 0) < 1).sort((a, b) => scoreMiner(b) - scoreMiner(a));
      if (idle.length > 0) {
        const topK = idle.slice(0, Math.min(6, idle.length));
        return topK[Math.floor(Math.random() * topK.length)];
      }
      // Strict 1-job-per-miner except verified >=12k rate multi-GPU community supernodes at <=55% util
      const mega2 = pool.filter(m => m.source !== 'flopmesh' && (m.capRate || 0) >= 12000 && (m.capUtilPct ?? 100) <= 55 && (minerRecentOk.get(m.miner) || 0) >= 1 && (activeMinerJobs.get(m.miner) || 0) < 2)
        .sort((a, b) => scoreMiner(b) - scoreMiner(a));
      if (mega2.length > 0) return mega2[0];
      return null;
    };

    const minerCfg = pickV5Miner();
    if (!minerCfg) return false;
    const estRate = minerCfg.capRate || 4000;
    const isHighRate = estRate >= 4400;

    const escrowCap = estRate >= 6500 ? randFloat(1.34, 1.48) : randFloat(0.88, 0.98);
    const targetEscrow = Math.min(maxAvail, Number(escrowCap.toFixed(3)));
    const maxFeeStr = '1.50';
    const isSweepStr = '0';
    const maxFlopStr = targetEscrow.toFixed(3);
    const isPrefillEligible = process.env.FLOP_DISABLE_PREFILL !== '1'
      && /14b|32b/i.test(minerCfg.requestedSlug || '')
      && (minerCfg.capSlotsFree ?? 2) >= 2;
    const isPrefillBig = isPrefillEligible && estRate >= 7000;
    const isPrefillMid = isPrefillEligible && !isPrefillBig && estRate >= 3800;
    const isPrefillPack = isPrefillBig || isPrefillMid;
    const rRoll = Math.random();
    const bigPrefillTurns = estRate >= 10000
      ? (rRoll < 0.15 ? 4 : (rRoll < 0.45 ? 5 : (rRoll < 0.80 ? 6 : 7)))
      : (rRoll < 0.30 ? 4 : (rRoll < 0.65 ? 5 : (rRoll < 0.90 ? 6 : 7)));
    const midPrefillTurns = rRoll < 0.40 ? 4 : (rRoll < 0.70 ? 5 : (rRoll < 0.90 ? 6 : 7));
    const isBigDocCanary = !isPrefillPack
      && activeBigDocCanary < BIGDOC_CANARY_SLOTS
      && !SMALL_MODEL_TOKEN_RE.test(minerCfg.requestedSlug || '')
      && (estRate >= 7000 || (minerRecentOk.get(minerCfg.miner) || 0) >= 1)
      && (minerCfg.capSlotsFree ?? 3) >= 2;
    const maxTokens = isPrefillPack
      ? String(2 + Math.floor(Math.random() * 23))
      : String(Math.floor(randFloat(38, 52)));
    // targetBlocks = '0' tells session-worker to dynamically size to 77%~81.5% of live offer.maxDuration (1200->924..978, 1800->1386..1467)!
    const targetBlocks = isPrefillPack
      ? '0'
      : (isBigDocCanary
        ? (estRate >= 7000 ? '520' : '480')
        : String(Math.floor(randFloat(isHighRate ? 285 : 245, isHighRate ? 325 : 285))));
    const maxTurnsStr = isPrefillBig ? String(bigPrefillTurns) : (isPrefillMid ? String(midPrefillTurns) : (isBigDocCanary ? '12' : (isHighRate ? '15' : '13')));
    const turnBudgetStr = isPrefillPack ? '1200' : (isBigDocCanary ? '780' : (isHighRate ? '580' : '500'));
    const workerTimeoutMs = isPrefillPack ? 3_600_000 : (isBigDocCanary ? 1_850_000 : 1_750_000);
    const prompt = pickPrompt();

    busyProxyIps.add(px.ip);
    activeSlots.add(w.slot);
    activeMinerJobs.set(minerCfg.miner, (activeMinerJobs.get(minerCfg.miner) || 0) + 1);
    if (isPrefillPack) activePrefillPack++;
    if (isBigDocCanary) activeBigDocCanary++;
    const epShort = minerCfg.endpoint.replace(/^https?:\/\//, '');
    const modeTag = isPrefillPack ? `v5.4[PREFILL${maxTurnsStr}]` : (isBigDocCanary ? 'v5.3.8[FAT12_CANARY]' : `v5.3${isHighRate ? '[HI]' : ''}`);
    log('SPEND_START', `${w.slot} (${freeFlop.toFixed(3)} FLOP) -> ${modeTag} rate=${estRate} free=${minerCfg.capSlotsFree ?? '?'}sl (blk=${targetBlocks}, mt=${maxTurnsStr}, tok=${maxTokens}) via ${px.subnet24} -> ${epShort} (${minerCfg.requestedSlug})`, { active: Math.max(0, activeSlots.size - refillInFlight - reclaimInFlight) });

    (async () => {
      try {
        const workerArgs = [
          '--mode', 'spend',
          '--slot', w.slot,
          '--proxy-ip', px.ip,
          '--miner', minerCfg.miner,
          '--endpoint', minerCfg.endpoint,
          '--model', minerCfg.requestedSlug,
          '--max-flop', maxFlopStr,
          '--max-tokens', maxTokens,
          '--max-turns', maxTurnsStr,
          '--target-blocks', targetBlocks,
          '--turn-budget-sec', turnBudgetStr,
          '--max-duration', '1200',
          '--max-fee', maxFeeStr,
          '--sweep', isSweepStr,
          '--prompt', prompt,
          '--expected-spec', String(latestSync.chainSpecVersion || ''),
        ];
        if (isPrefillPack) {
          workerArgs.push('--prefill-pack', '1');
        } else if (isBigDocCanary) {
          workerArgs.push('--big-doc', '1', '--first-sec', '65', '--step-sec', '16', '--max-ctx-sec', '130', '--zero-debt-pace-ms', '3000');
        }
        const res = await runWorker(workerArgs, px._proxyUrl, workerTimeoutMs);

                if (res.ok) {
          proxyFailStreak.set(px.ip, 0);
          minerFailStreak.set(minerCfg.miner, 0);
          minerCooldownUntil.delete(minerCfg.miner);
          minerRecentOk.set(minerCfg.miner, Math.min(8, (minerRecentOk.get(minerCfg.miner) || 0) + 1));
          minerRecentFail.set(minerCfg.miner, Math.max(0, (minerRecentFail.get(minerCfg.miner) || 0) - 1));
          minerLastTouch.set(minerCfg.miner, Date.now());
          saveMinerQuarantine(true);
          if (minerCfg.source === 'flopmesh') {
            flopmeshFailStreak = 0;
            if (flopmeshDemoteUntil > 0) {
              flopmeshDemoteUntil = 0;
              log('FLOPMESH_RECOVER', `flopmesh.com recovered on ${epShort}; restoring normal priority!`);
            }
          }
          fleetState.minerLiveOk[minerCfg.miner] = (fleetState.minerLiveOk[minerCfg.miner] || 0) + 1;
          fleetState.totalSpendsOk = (fleetState.totalSpendsOk || 0) + 1;
          if (fleetState.spendMissingAtVoucher) delete fleetState.spendMissingAtVoucher[w.slot];
          const addGn = BigInt(res.totalGn || '0');
          fleetState.totalGnDelivered = (BigInt(fleetState.totalGnDelivered || '0') + addGn).toString();
          fleetState.spentRounds[w.slot] = {
            count: (fleetState.spentRounds[w.slot]?.count || 0) + 1,
            lastChannel: res.channelId,
            lastMiner: res.miner,
            lastEndpoint: minerCfg.endpoint,
            lastSpentFlop: res.totalSpentFlop,
            lastVoucherGain: res.voucherGainFlop,
            lastGn: res.totalGn || '0',
            lastTurns: res.turnsCompleted || 1,
            totalGn: (BigInt(fleetState.spentRounds[w.slot]?.totalGn || '0') + addGn).toString(),
            totalVoucher: res.postVoucherFlop,
            at: new Date().toISOString(),
          };
          saveJsonAtomic(FLEET_STATE_FILE, fleetState);
          if (latestSync.snapshot[w.slot]) {
            latestSync.snapshot[w.slot].free = Number(res.postFreeFlop || 0);
            latestSync.snapshot[w.slot].voucher = Number(res.postVoucherFlop || 0);
          }
          if (Number(res.postFreeFlop || 0) >= 1.50) {
            slotBackoffUntil.set(w.slot, Date.now() + 12_000);
          }
          const gnM = (Number(addGn) / 1e6).toFixed(3);
          log('SPEND_OK', `${isPrefillPack ? `[PREFILL${res.turnsCompleted || maxTurnsStr}] ` : (isBigDocCanary ? '[BIGDOC_CANARY] ' : '')}${w.slot} SETTLED! +${gnM}M G_n (${res.turnsCompleted || 1}t, eq=${res.fixedEquivFlop || '0'}) | +${res.voucherGainFlop} Voucher (tot=${res.postVoucherFlop}) | spent=${res.totalSpentFlop} | rem=${res.postFreeFlop} | ${res.elapsedSec}s`, {
            ep: epShort,
            slug: minerCfg.requestedSlug,
            cap: res.capPerBlock,
            ch: res.channelId?.slice(0, 16),
            prefill: isPrefillPack,
            bigDoc: isBigDocCanary,
          });
          if (isBigDocCanary) {
            try { fs.appendFileSync(BIGDOC_CANARY_LOG, JSON.stringify({ ts: new Date().toISOString(), ok: true, slot: w.slot, ep: epShort, gnM: +gnM, turns: res.turnsCompleted, spent: res.totalSpentFlop, voucherGain: res.voucherGainFlop, sec: res.elapsedSec, cap: res.capPerBlock }) + '\n'); } catch {}
          }
        } else {
          if (/Unsupported runtime spec version|RUNTIME_INCOMPATIBLE/i.test(String(res.error || ''))) {
            latestSync.runtimeIncompatible = true;
            log('RUNTIME_UPGRADE_GUARD', `Chain runtime upgraded on ${w.slot} (0 FLOP burned); triggering auto-SDK check!`);
            maybeCheckNpmSdkUpdate(true);
          } else if (/CHAIN_GAS_SPIKE/.test(String(res.error || ''))) {
            latestSync.chainGasSpike = true;
            log('GAS_SPIKE_GUARD', `Blocked tx on ${w.slot} (0 FLOP burned): ${res.error}`);
          } else if (/computeChannel\.OfferExpired/i.test(String(res.error || ''))) {
            // Standing offer race expired before inclusion: zero miner cooldown, instant slot retry
            slotBackoffUntil.set(w.slot, Date.now() + 3_500);
          } else if (/Unexpected server response: (?:403|429|50[234])|non-101 status code|RPC connect timed out|WebSocket is not connected|No response received from RPC endpoint|disconnected from wss?:|read RPC total timeout/i.test(String(res.error || ''))) {
            // RPC endpoint hiccup / 60s idle WSS timeout: ZERO miner cooldown & ZERO proxy penalty!
            rpcBackoffUntil = Math.max(rpcBackoffUntil, Date.now() + Math.floor(randFloat(5_000, 10_000)));
          } else if (isProxyTransportError(res.error)) {
            recordProxyFailure(px.ip, res.error);
          } else if (/MINER_NO_CAPACITY|MINER_MIN_ESCROW|miner_offer_probe_failed|miner_preflight_not_ready|miner_preflight_http_\d+|miner_busy|at its active/i.test(String(res.error || ''))) {
            // v5.3.4 Tiered 0-Gas preflight cooldown: 15m if paused/standby/not-ready/high-minEscrow, 4m if offer headroom guard/busy, 90s otherwise!
            const em = String(res.error || '');
            const isLongPause = /standby|calibration|temporarily_paused|not ready to open|MINER_MIN_ESCROW/i.test(em);
            const isMedBusy = /headroom guard|no free capacity|miner_busy|at its active|preflight_not_ready/i.test(em);
            const coolMs = isLongPause ? 15 * 60_000 : (isMedBusy ? 4 * 60_000 : 90_000);
            minerCooldownUntil.set(minerCfg.miner, Date.now() + coolMs);
            minerLastTouch.set(minerCfg.miner, Date.now());
            saveMinerQuarantine(false);
            slotBackoffUntil.set(w.slot, Date.now() + 3_500);
          } else if (/MINER_DROPPED_|turn\s*\d+\s*timed\s*out|turn_\d+_timeout|Pre-lock queue deadline|aborted due to timeout|unknown channel; call \/session\/open|channel retired during admission/i.test(String(res.error || ''))) {
            // v5.3.5 Persistent Tiered Quarantine: 25m -> 90m -> 240m (4h) on repeat offenders; auto-resets to 0 on any win!
            const streak = (minerFailStreak.get(minerCfg.miner) || 0) + 1;
            minerFailStreak.set(minerCfg.miner, streak);
            minerRecentFail.set(minerCfg.miner, Math.min(8, (minerRecentFail.get(minerCfg.miner) || 0) + 1));
            minerLastTouch.set(minerCfg.miner, Date.now());
            const wins = minerRecentOk.get(minerCfg.miner) || 0;
            const coolMin = computeStrikeCoolMin(wins, streak);
            minerCooldownUntil.set(minerCfg.miner, Date.now() + coolMin * 60_000);
            saveMinerQuarantine(true);
            log('MINER_COOL', `${wins > 0 ? 'Star breather' : 'Zombie quarantine'} ${epShort} for ${coolMin}m (ok=${wins}, streak=${streak}): ${String(res.error || '').slice(0, 95)}`);
          } else {
            const streak = (minerFailStreak.get(minerCfg.miner) || 0) + 1;
            minerFailStreak.set(minerCfg.miner, streak);
            minerRecentFail.set(minerCfg.miner, Math.min(8, (minerRecentFail.get(minerCfg.miner) || 0) + 1));
            minerLastTouch.set(minerCfg.miner, Date.now());
            if (streak >= 2) {
              const wins = minerRecentOk.get(minerCfg.miner) || 0;
              const coolMin = computeStrikeCoolMin(wins, streak);
              minerCooldownUntil.set(minerCfg.miner, Date.now() + coolMin * 60_000);
              log('MINER_COOL', `Node ${epShort} cooled ${coolMin}m (ok=${wins}, streak=${streak}): ${String(res.error || '').slice(0, 95)}`);
            }
            saveMinerQuarantine(true);
          }
          const errStr = String(res.error || '');
          const isGasAbort = /CHAIN_GAS_SPIKE/.test(errStr);
          const isRpc503 = /Unexpected server response: (?:403|429|50[234])|non-101 status code|RPC connect timed out|WebSocket is not connected|No response received from RPC endpoint|disconnected from wss?:|read RPC total timeout/i.test(errStr);
          const isZeroGasFull = /MINER_NO_CAPACITY|MINER_MIN_ESCROW|miner_offer_probe_failed|computeChannel\.OfferExpired/i.test(errStr);
          const isMinerBusy = /miner_preflight_not_ready|miner_preflight_http_50[234]/i.test(errStr);
          slotBackoffUntil.set(w.slot, Date.now() + (isZeroGasFull ? 3_500 : (isMinerBusy ? 10_000 : (isRpc503 ? 16_000 : (isGasAbort ? 25_000 : 120_000)))));
          if (!isGasAbort && !isZeroGasFull) log('SPEND_ERR', `${isBigDocCanary ? '[BIGDOC_CANARY] ' : ''}${w.slot} failed on ${epShort}: ${res.error}`);
          if (isBigDocCanary && !isGasAbort && !isZeroGasFull) {
            try { fs.appendFileSync(BIGDOC_CANARY_LOG, JSON.stringify({ ts: new Date().toISOString(), ok: false, slot: w.slot, ep: epShort, err: String(res.error || '').slice(0, 140) }) + '\n'); } catch {}
          }
        }
      } finally {
        busyProxyIps.delete(px.ip);
        activeSlots.delete(w.slot);
        activeMinerJobs.set(minerCfg.miner, Math.max(0, (activeMinerJobs.get(minerCfg.miner) || 1) - 1));
        if (isPrefillPack) activePrefillPack = Math.max(0, activePrefillPack - 1);
        if (isBigDocCanary) activeBigDocCanary = Math.max(0, activeBigDocCanary - 1);
        writeStatus();
      }
    })();

    return true;
  }

  for (;;) {
    const now = Date.now();

    // 1. Adaptive high-frequency miner pool refresh (20s when <18 miners free, 50s otherwise)
    const minerRefreshIntervalMs = liveMiners.length < 18 ? 30_000 : 120_000;
    if (now - lastMinerRefreshMs >= minerRefreshIntervalMs) {
      lastMinerRefreshMs = now;
      refreshDynamicMiners().then((miners) => {
        if (miners.length > 0) {
          liveMiners = miners;
          flopmeshCount = miners.filter(m => m.source === 'flopmesh').length;
          communityCount = miners.filter(m => m.source === 'community').length;
          log('MINER_POOL', `Dynamic probe refreshed: totalReady=${liveMiners.length} (flopmesh=${flopmeshCount}, community=${communityCount})`);
        }
      }).catch(e => log('WARN', `Dynamic miner refresh error: ${e.message}`));
    }

    // 1b. Hot-reload proxy-bindings.json if faucet-sniper rebound any untouched unclaimed wallet
    const rb = reloadBindingsIfChanged(bindings, bindingsMtimeMs);
    if (rb.reloaded) {
      bindings = rb.bindings;
      bindingsMtimeMs = rb.mtimeMs;
      proxyMap = loadExternalProxiesMap();
    }

    // 1c. Automatic 4-hour Webshare proxy pool & bindings sync (self-heals Webshare IP rotations!)
    if (now - lastProxyAutoSyncMs >= 4 * 3600_000) {
      lastProxyAutoSyncMs = now;
      syncWebshareToProxiesTxt().then((sr) => {
        if (sr?.synced) {
          const ensured = ensureProxyBindings(wallets);
          bindings = ensured.bindings;
          proxyMap = ensured.proxyMap;
          sharedRefillPool = new ProxyPool({ includeDirect: false });
          log('PROXY_AUTO_SYNC', `4h Webshare sync complete: totalProxies=${proxyMap.size}`);
        }
      }).catch(e => log('WARN', `4h Webshare auto-sync warning: ${e.message}`));
    }

    // 2. Sync on-chain balances & Agent Vouchers every 90s (or immediately after refill/reclaim!)
    if (now - lastBalanceSyncMs >= 90_000) {
      try {
        latestSync = await syncFleetBalances(wallets);
        lastBalanceSyncMs = Date.now();
        writeStatus();
        log('FLEET_SYNC', `On-chain totals: fundedSpendable=${latestSync.fundedSpendable} | voucherHolders=${latestSync.voucherHolders}/500 | totalAgentVouchers=${latestSync.totalVouchers} | totalFreeFlop=${latestSync.totalFree} | spec=${latestSync.chainSpecVersion}${latestSync.runtimeIncompatible ? '[INCOMPAT]' : ''} | estFee=${latestSync.estForceOpenFeeFlop} FLOP${latestSync.chainGasSpike ? ' [GAS_SPIKE_PAUSED]' : ''} | readyMiners=${liveMiners.length} (mesh=${flopmeshCount})`);
        if (latestSync.runtimeIncompatible) {
          await maybeCheckNpmSdkUpdate(true);
        }
      } catch (e) {
        if (/non-101|50[234]/i.test(String(e?.message || e))) rpcBackoffUntil = Math.max(rpcBackoffUntil, Date.now() + 10_000);
        log('WARN', `Fleet RPC sync failed: ${e.message}`);
      }
    }

    // 2b. Proactive/reactive NPM SDK update check & graceful drain -> exit(75) for supervisor auto-upgrade!
    await maybeCheckNpmSdkUpdate(false);
    if (pendingSdkUpgradeTo && (activeSlots.size - refillInFlight) === 0) {
      shuttingDownForUpgrade = true;
      const drainDeadline = Date.now() + 12_000;
      while (refillInFlight > 0 && Date.now() < drainDeadline) {
        await sleep(300);
      }
      saveJsonAtomic(FLEET_STATE_FILE, fleetState);
      writeStatus();
      log('SDK_UPGRADE_EXIT', `Drained cleanly -> exiting with code ${SDK_UPGRADE_EXIT_CODE} so supervisor installs @flop-labs/sdk@${pendingSdkUpgradeTo} and restarts!`);
      process.exit(SDK_UPGRADE_EXIT_CODE);
    }

    // 3. Lightweight batch Watchdog every 20s
    if (now - lastWatchdogMs >= 20_000) {
      lastWatchdogMs = now;
      await runWatchdogTick();
    }

    // 4. Fill up to `concurrency` full-proxy spend slots (Urgent pre-rollover whales -> Normal whales in <=1.05 valleys -> Smalls when <=0.12)
    const curFee = latestSync.estForceOpenFeeFlop || 99;
    const activeSpendCount = Math.max(0, activeSlots.size - refillInFlight - reclaimInFlight);
    const DRAIN_FILE = path.join(ROOT, 'state', 'DRAIN');
    const isDraining = fs.existsSync(DRAIN_FILE);
    if (isDraining && activeSpendCount === 0 && reclaimInFlight === 0) {
      const waitEnd = Date.now() + 10_000;
      while (refillInFlight > 0 && Date.now() < waitEnd) await sleep(250);
      try { fs.unlinkSync(DRAIN_FILE); } catch {}
      saveMinerQuarantine(true);
      saveJsonAtomic(FLEET_STATE_FILE, fleetState);
      writeStatus();
      log('DRAIN_EXIT', 'Graceful drain complete (0 spends/reclaims in-flight) -> exiting with code 76 for clean 2s supervisor restart!');
      process.exit(76);
    }
    const dynCap = getDynamicCapacity(now);
    const curModeLabel = dynCap.turboActive ? `NIGHT_TURBO_${dynCap.concurrency}` : (dynCap.memBrake ? `NIGHT_MEM_BRAKE_${dynCap.concurrency}` : `DAY_NORMAL_${dynCap.concurrency}`);
    if (curModeLabel !== lastNightModeLabel) {
      lastNightModeLabel = curModeLabel;
      log('NIGHT_TURBO', `Schedule mode -> ${curModeLabel} (warmTarget=${dynCap.warmPoolTarget}, memAvail=${dynCap.memAvailMb}MB, window=00:10-07:00 CST)`);
      pumpWarmWorkerPool();
    }
    const effConcurrency = dynCap.concurrency;
    const SPEND_PAUSED_HOLD_WATER = process.env.FLOP_HOLD_SPEND === '1'; // v5.0 active by default; set FLOP_HOLD_SPEND=1 to pause
    if (!isDraining && !SPEND_PAUSED_HOLD_WATER && !latestSync.runtimeIncompatible && !pendingSdkUpgradeTo && now >= rpcBackoffUntil && curFee <= V5_MAX_FEE_FLOP && activeSpendCount < effConcurrency) {
      const minNeed = Math.max(1.20, curFee * 1.85 + 0.72);
      const eligible = wallets.filter(w => {
        if (activeSlots.has(w.slot)) return false;
        if ((slotBackoffUntil.get(w.slot) || 0) > now) return false;
        const st = latestSync.snapshot[w.slot];
        if (!st || st.free < minNeed) return false;
        // If wallet is low-balance (<9 FLOP) and already eligible for refill right now, let refill grab first
        if (!isSpendMissingFrozen(w.slot, st.voucher) && st.free < SNOWBALL_MAX_LEFTOVER_FLOP && st.voucher >= 0.425 && (fleetState.nextFaucetTs[w.slot] || 0) <= now) return false;
        return true;
      });
      // Tier 1: Rollover Priority (wallets that have NOT spent since their last refill -> guarantee tomorrow +10 FLOP for all 480 wallets!)
      // Tier 2: Fair 24h continuous Max-Gn rotation (oldest lastSpendMs first, with light jitter)
      const needsRollover = [];
      const continuousRot = [];
      for (const w of eligible) {
        const sr = fleetState.spentRounds[w.slot];
        const lastSpendMs = sr?.at ? (Date.parse(sr.at) || 0) : 0;
        const nextDue = fleetState.nextFaucetTs[w.slot] || 0;
        const approxLastRefillMs = nextDue > 86_400_000 ? (nextDue - 86_460_000) : 0;
        const frozen = isSpendMissingFrozen(w.slot, latestSync.snapshot[w.slot]?.voucher);
        if (frozen || lastSpendMs === 0 || (approxLastRefillMs > 0 && lastSpendMs < approxLastRefillMs)) {
          needsRollover.push({ w, nextDue: nextDue || 9e15, lastSpendMs });
        } else {
          continuousRot.push({ w, score: lastSpendMs + Math.floor(Math.random() * 180_000) });
        }
      }
      needsRollover.sort((a, b) => a.nextDue - b.nextDue);
      continuousRot.sort((a, b) => a.score - b.score);
      const candidates = [...needsRollover.map(x => x.w), ...continuousRot.map(x => x.w)];

      for (const w of candidates) {
        if (Math.max(0, activeSlots.size - refillInFlight - reclaimInFlight) >= effConcurrency) break;
        const launched = launchSpendWorker(w, latestSync.snapshot[w.slot].free);
        if (launched) {
          await sleep(250 + Math.floor(Math.random() * 250));
        } else if (getHealthyMiners().every(m => (activeMinerJobs.get(m.miner) || 0) >= ((m.source !== 'flopmesh' && (m.capRate || 0) >= 12000 && (m.capUtilPct ?? 100) <= 55 && (minerRecentOk.get(m.miner) || 0) >= 1) ? 2 : 1))) {
          break; // No idle healthy miner left right now; avoid spinning 400+ wallet checks
        }
      }
    }

    writeStatus();
    await new Promise(resolve => {
      const t = setTimeout(() => { wakeSpendLoop = null; resolve(); }, 5_000);
      wakeSpendLoop = () => { clearTimeout(t); resolve(); };
    });
  }
}

main().catch(err => {
  log('FATAL', err?.stack || String(err));
  process.exit(1);
});
