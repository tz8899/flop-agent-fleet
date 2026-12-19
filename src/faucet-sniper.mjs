import { ensureProxyBindings, resolveBoundProxy, rebindUnclaimedToCleanIps } from './proxy-bindings.mjs';
process.on('unhandledRejection', (err) => console.log(`[${new Date().toISOString()}] [WARN] unhandledRejection: ${String(err?.message || err).slice(0, 200)}`));
process.on('uncaughtException', (err) => console.log(`[${new Date().toISOString()}] [WARN] uncaughtException: ${String(err?.message || err).slice(0, 200)}`));
import fs from 'node:fs';
import path from 'node:path';
import { fetch as undiciFetch, Agent } from 'undici';
import { ApiPromise, WsProvider } from '@polkadot/api';
import { Keyring } from '@polkadot/keyring';
import { cryptoWaitReady } from '@polkadot/util-crypto';
import {
  D10_FAUCET_GENESIS_HASH,
  D10_AGENT_CLAIM_PATH,
  d10AgentClaimMessage,
  FLOP_NETWORK_PROFILES,
} from '@flop-labs/sdk';
import {
  ROOT,
  ProxyPool,
  getDispatcher,
  parseRetryAfterSeconds,
  syncWebshareToProxiesTxt,
} from './proxy-pool.mjs';

const VAULT_FILE = path.join(ROOT, 'vault', 'wallets.json');
const CLAIMS_FILE = path.join(ROOT, 'state', 'claims.json');
const STATUS_SNAPSHOT_FILE = path.join(ROOT, 'state', 'daemon-status.json');

const FAUCET_ENDPOINT = (process.env.FLOP_FAUCET || FLOP_NETWORK_PROFILES.testnet.faucet).replace(/\/+$/, '');
const RPC_ENDPOINT = process.env.FLOP_RPC || FLOP_NETWORK_PROFILES.testnet.rpc;
const MIN_CLAIMED_PLANCK = 5n * 10n ** 17n; // >= 0.5 FLOP counts as funded initial grant (official grant is now 1 FLOP)

const monitorAgent = new Agent({ connect: { timeout: 10_000 } });

function argVal(name, fallback) {
  const idx = process.argv.indexOf(`--${name}`);
  return idx === -1 ? fallback : process.argv[idx + 1];
}
function hasFlag(name) {
  return process.argv.includes(`--${name}`);
}

function log(level, msg, extra = undefined) {
  const ts = new Date().toISOString();
  const suffix = extra !== undefined ? ' ' + JSON.stringify(extra) : '';
  console.log(`[${ts}] [${level}] ${msg}${suffix}`);
}

function sleep(ms) {
  return new Promise(r => setTimeout(r, ms));
}

function hexToBytes(hex) {
  const clean = hex.startsWith('0x') ? hex.slice(2) : hex;
  return Uint8Array.from(Buffer.from(clean, 'hex'));
}

function loadWalletsWithPairs(kr) {
  const raw = JSON.parse(fs.readFileSync(VAULT_FILE, 'utf8'));
  return raw.wallets.map(w => {
    const pair = kr.addFromSeed(hexToBytes(w.seedHex));
    if (pair.address !== w.ss58) {
      throw new Error(`Vault integrity mismatch on ${w.slot}: derived ${pair.address} != ${w.ss58}`);
    }
    return {
      id: w.id,
      slot: w.slot,
      ss58: w.ss58,
      pair,
    };
  });
}

function loadClaimsState(wallets) {
  let saved = { accounts: {} };
  if (fs.existsSync(CLAIMS_FILE)) {
    try {
      saved = JSON.parse(fs.readFileSync(CLAIMS_FILE, 'utf8'));
    } catch {}
  }
  const accounts = {};
  for (const w of wallets) {
    const prev = saved.accounts?.[w.slot] || {};
    accounts[w.slot] = {
      id: w.id,
      slot: w.slot,
      ss58: w.ss58,
      status: prev.status || 'unclaimed', // 'unclaimed' | 'unknown_pending' | 'claimed'
      freeFlop: prev.freeFlop || '0',
      nonceCount: prev.nonceCount || 0,
      txHash: prev.txHash || null,
      claimedAt: prev.claimedAt || null,
      viaSubnet24: prev.viaSubnet24 || null,
      pendingNonce: prev.pendingNonce || null,
      lastError: prev.lastError || null,
    };
  }
  return { accounts };
}

function saveClaimsState(claimsState) {
  const vals = Object.values(claimsState.accounts);
  const claimedCount = vals.filter(a => a.status === 'claimed').length;
  const unknownCount = vals.filter(a => a.status === 'unknown_pending').length;
  const tmp = CLAIMS_FILE + '.tmp';
  fs.writeFileSync(tmp, JSON.stringify({
    updatedAt: new Date().toISOString(),
    total: vals.length,
    claimedCount,
    unknownCount,
    unclaimedCount: vals.length - claimedCount - unknownCount,
    accounts: claimsState.accounts,
  }, null, 2));
  fs.renameSync(tmp, CLAIMS_FILE);
}

function writeDaemonSnapshot(patch) {
  let prev = {};
  if (fs.existsSync(STATUS_SNAPSHOT_FILE)) {
    try { prev = JSON.parse(fs.readFileSync(STATUS_SNAPSHOT_FILE, 'utf8')); } catch {}
  }
  const next = { ...prev, ...patch, updatedAt: new Date().toISOString(), pid: process.pid };
  const tmp = STATUS_SNAPSHOT_FILE + '.tmp';
  fs.writeFileSync(tmp, JSON.stringify(next, null, 2));
  fs.renameSync(tmp, STATUS_SNAPSHOT_FILE);
}

async function fetchFaucetChain() {
  const res = await undiciFetch(`${FAUCET_ENDPOINT}/chain`, {
    dispatcher: monitorAgent,
    signal: AbortSignal.timeout(10_000),
  });
  if (!res.ok) throw new Error(`/chain HTTP ${res.status}`);
  const data = await res.json();
  if (data.network !== 'testnet' || String(data.genesisHash).toLowerCase() !== D10_FAUCET_GENESIS_HASH) {
    throw new Error(`Faucet /chain mismatch: network=${data.network} genesis=${data.genesisHash}`);
  }
  return data;
}

async function fetchFaucetLimits() {
  const res = await undiciFetch(`${FAUCET_ENDPOINT}/limits`, {
    dispatcher: monitorAgent,
    signal: AbortSignal.timeout(20_000),
  });
  if (!res.ok) throw new Error(`/limits HTTP ${res.status}`);
  return res.json();
}

export async function syncBalancesFromChain(wallets, claimsState, rpcUrl = RPC_ENDPOINT) {
  const provider = new WsProvider(rpcUrl, false);
  let api;
  try {
    provider.connect();
    api = await Promise.race([
      ApiPromise.create({ provider, noInitWarn: true, throwOnConnect: true }),
      sleep(20_000).then(() => { throw new Error('RPC connect timeout 20s'); }),
    ]);
    const gen = api.genesisHash.toHex().toLowerCase();
    if (gen !== D10_FAUCET_GENESIS_HASH) {
      throw new Error(`RPC genesis mismatch: ${gen}`);
    }

    const chunkSize = 250;
    let newlyConfirmed = 0;
    let totalPlanck = 0n;
    for (let i = 0; i < wallets.length; i += chunkSize) {
      const slice = wallets.slice(i, i + chunkSize);
      const infos = await api.query.system.account.multi(slice.map(w => w.ss58));
      infos.forEach((info, idx) => {
        const w = slice[idx];
        const free = BigInt(info.data.free.toString());
        const txNonce = Number(info.nonce.toString());
        totalPlanck += free;
        const rec = claimsState.accounts[w.slot];
        const whole = Number(free / 10n ** 15n) / 1000;
        rec.freeFlop = whole.toFixed(3).replace(/\.?0+$/, '') || '0';
        rec.nonceCount = txNonce;
        if (free >= MIN_CLAIMED_PLANCK || txNonce > 0) {
          if (rec.status !== 'claimed') newlyConfirmed++;
          rec.status = 'claimed';
          rec.pendingNonce = null;
          if (!rec.claimedAt) rec.claimedAt = new Date().toISOString();
        } else if (rec.status === 'unknown_pending') {
          // On-chain still 0: keep pendingNonce so D10 idempotent retry uses same nonce
        }
      });
    }
    saveClaimsState(claimsState);
    const totalFlop = Number(totalPlanck / 10n ** 15n) / 1000;
    return { ok: true, newlyConfirmed, totalFlop };
  } finally {
    try { if (api) await api.disconnect(); else await provider.disconnect(); } catch {}
  }
}

function classifyClaimRefusal(httpStatus, data, errText) {
  const reason = String(data?.reason || '').toLowerCase();
  const errStr = String(data?.error || errText || '').toLowerCase();
  const combined = `${reason} | ${errStr}`;

  // 1. Signature / malformed request -> abort immediately
  if (/signature_invalid|invalid_signature|genesis|malformed|fix_request|bad_request/.test(combined) && httpStatus === 400) {
    return { kind: 'fatal_request', reason: reason || errStr.slice(0, 120) };
  }

  // 2. /24 IP range / subnet cap (MUST precede daily_cap/budget check because reason is "ip_range_daily_budget"!)
  if (/ip_range|range_daily|subnet|cidr|\/24|block_limit|network_limit/.test(combined)) {
    return { kind: 'subnet_limit', reason: reason || 'ip_range_daily_budget' };
  }

  // 3. Single IP cooldown / HTTP 429
  if (/ip_cooldown|ip_limit|ip_daily/.test(combined) || (httpStatus === 429 && !/daily_cap|faucet_closed|indexer/.test(combined))) {
    return { kind: 'ip_limit', reason: reason || `http_${httpStatus}` };
  }

  // 4. Recipient wallet already claimed or requires spend before rollover
  if (/rollover|requires_spend|account_cooldown|address_cooldown|recipient|already_claimed|rolling_24/.test(combined)) {
    return { kind: 'wallet_already_claimed', reason: reason || 'wallet_cooldown' };
  }

  // 4b. Faucet in-flight queue momentarily full ("Faucet busy; retry with the same nonce", Retry-After: 1)
  if (/faucet busy|retry with the same nonce|claim queue is full/.test(combined)) {
    return { kind: 'queue_busy', reason: 'faucet_queue_busy' };
  }

  // 5. Faucet indexer lag / backend rpc temporary unavailability (pause wave briefly without burning IPs)
  if (/indexer_lag|indexer_unavailable|balance_unavailable|warming|temporarily_unavailable|service_busy/.test(combined)) {
    return { kind: 'faucet_busy', reason: reason || 'indexer_unavailable' };
  }

  // 6. Global daily cap / faucet closed
  if (/daily_cap|cap_reached|faucet_closed|not_open|insufficient|unavailable|paused|depleted/.test(combined)) {
    return { kind: 'gate_closed', reason: reason || 'gate_closed' };
  }

  // 7. Cloudflare 502/504 or upstream 5xx
  if (httpStatus >= 500 || httpStatus === 408) {
    return { kind: 'unknown', reason: `http_${httpStatus}` };
  }

  return { kind: 'other_refused', reason: reason || `http_${httpStatus}:${errStr.slice(0, 80)}` };
}

async function submitSingleAgentClaim(wallet, rec, proxyEntry, seqOffset = 0) {
  // Reuse saved pendingNonce on unknown reconciliation, otherwise fresh 13-digit ms decimal nonce
  const nonce = rec.pendingNonce || String(Date.now() + seqOffset);
  const msgBytes = new TextEncoder().encode(d10AgentClaimMessage(wallet.ss58, nonce));
  const sigBytes = wallet.pair.sign(msgBytes);
  const signature = '0x' + Buffer.from(sigBytes).toString('hex');

  const dispatcher = getDispatcher(proxyEntry);
  try {
    const res = await undiciFetch(`${FAUCET_ENDPOINT}${D10_AGENT_CLAIM_PATH}`, {
      method: 'POST',
      redirect: 'error',
      dispatcher,
      headers: {
        'Content-Type': 'application/json',
        'Accept': 'application/json',
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36',
      },
      body: JSON.stringify({ address: wallet.ss58, nonce, signature }),
      signal: AbortSignal.timeout(30_000),
    });

    const text = await res.text();
    let data = null;
    try { data = JSON.parse(text); } catch {}

    if (res.ok && data?.success === true && typeof data?.txHash === 'string') {
      return {
        outcome: 'accepted',
        nonce,
        txHash: data.txHash,
        amount: data.amount ?? 10,
        transferStatus: data.status || 'included',
        httpStatus: res.status,
      };
    }

    if (!res.ok) {
      const retrySec = parseRetryAfterSeconds(res.headers, data?.retryAfterSeconds ?? data?.retry_after_seconds);
      const cls = classifyClaimRefusal(res.status, data, text);
      return {
        outcome: cls.kind,
        reason: cls.reason,
        retryAfterSeconds: retrySec,
        httpStatus: res.status,
        nonce,
        rawError: data?.error || text.slice(0, 160),
      };
    }

    return {
      outcome: 'unknown',
      reason: 'incomplete_2xx_body',
      nonce,
      httpStatus: res.status,
      rawError: text.slice(0, 160),
    };
  } catch (err) {
    return {
      outcome: 'network_unknown',
      reason: err?.code || err?.cause?.code || err?.name || 'fetch_error',
      nonce,
      rawError: String(err?.message || err).slice(0, 160),
    };
  }
}

async function harvestGateOpen({ wallets, claimsState, pool, limits, targetCount, concurrency }) {
  const perClient = limits?.faucet?.perClient || {
    ipGrantsPerDay: 3,
    ipRangeGrantsPerDay: 20,
    ipCooldownSeconds: 86400,
  };

  let stopReason = null; // 'gate_closed' | 'faucet_busy' | 'fatal_request' | 'target_reached' | 'pool_exhausted' | 'round_limit'
  let acceptedCount = 0;
  let busyCount = 0;
  let ip429Count = 0;
  let subnet429Count = 0;
  let netErrCount = 0;
  let dispatched = 0;

  // Adaptive anti-WAF pacer: ~4.5 req/s across 180+ IPs (each IP >= 40s spacing), auto-brakes if fresh CF 3600s WAF appears!
  let paceMs = 120;
  let minIpSpacingMs = 66_000;
  const MAX_ROUND_DURATION_MS = 600_000; // Re-check /limits every 10 min (eliminates frequent 20s sync gaps)
  const roundStarted = Date.now();
  const inFlight = new Set();
  const rebindRes = rebindUnclaimedToCleanIps(wallets, claimsState, pool, perClient);
  const { bindings, proxyMap } = rebindRes;
  if (rebindRes.reboundCount > 0) {
    log('REBIND_CLEAN', `Rebound ${rebindRes.reboundCount} untouched 0-tx unclaimed wallets onto ${rebindRes.cleanIps} clean IPs (${rebindRes.unsharedCleanIps} unshared with snowball)`);
  }
  let lastPoolLoadMs = Date.now();
  const busyWallets = new Set();
  const busyIps = new Set();
  const ipLastUsedMs = new Map();
  let walletCursor = 0;

  // Strict Fail-Closed static bound-proxy selection: each unclaimed wallet uses ONLY its own bound proxy IP!
  const poolByIp = new Map(pool.entries.map(e => [e.ip, e]));

  function pickBoundPair() {
    const claimedNow = Object.values(claimsState.accounts).filter(a => a.status === 'claimed').length;
    if (claimedNow >= targetCount) return { done: true };
    const now = Date.now();
    if (now - lastPoolLoadMs >= 1500) {
      pool.loadState();
      lastPoolLoadMs = now;
    }
    let hasUnclaimed = false;
    let hasEligibleCoolingWait = false;
    for (let tries = 0; tries < wallets.length; tries++) {
      const idx = (walletCursor++) % wallets.length;
      const w = wallets[idx];
      const st = claimsState.accounts[w.slot].status;
      if (st !== 'unclaimed' && st !== 'unknown_pending') continue;
      hasUnclaimed = true;
      if (busyWallets.has(w.slot)) continue;
      let boundPx;
      try { boundPx = resolveBoundProxy(w.slot, bindings, proxyMap); } catch { continue; }
      const poolPx = poolByIp.get(boundPx.ip);
      if (!poolPx) continue;
      if (!pool.isEligible(poolPx, perClient)) continue;
      if (busyIps.has(poolPx.ip)) { hasEligibleCoolingWait = true; continue; }
      if (now - (ipLastUsedMs.get(poolPx.ip) || 0) < minIpSpacingMs || !pool.isPacedReady(poolPx, minIpSpacingMs)) { hasEligibleCoolingWait = true; continue; }
      return { w, px: poolPx };
    }
    if (!hasUnclaimed) return { done: true };
    return { waiting: hasEligibleCoolingWait };
  }

  log('HARVEST_START', `Starting v3.5 Fail-Closed bound-proxy snatcher (ChromeUA, pace=${paceMs}ms, minIpSpacing=${minIpSpacingMs/1000}s, maxInFlight=${concurrency})`, pool.summary(perClient));

  let lastSummaryLog = Date.now();

  while (!stopReason) {
    if (Date.now() - roundStarted >= MAX_ROUND_DURATION_MS) {
      stopReason = 'round_limit';
      break;
    }

    const claimedNow = Object.values(claimsState.accounts).filter(a => a.status === 'claimed').length;
    if (claimedNow >= targetCount) {
      stopReason = 'target_reached';
      break;
    }

    if (inFlight.size >= concurrency) {
      await sleep(100);
      continue;
    }

    const picked = pickBoundPair();
    if (picked.done) {
      if (inFlight.size > 0) {
        await sleep(200);
        continue;
      }
      stopReason = 'target_reached';
      break;
    }
    if (!picked.w) {
      if (picked.waiting || inFlight.size > 0) {
        await sleep(500);
        continue;
      }
      stopReason = 'pool_exhausted';
      break;
    }

    const { w, px } = picked;
    busyWallets.add(w.slot);
    busyIps.add(px.ip);
    ipLastUsedMs.set(px.ip, Date.now());
    pool.recordFaucetAttempt(px);
    pool.saveState();
    dispatched++;
    const rec = claimsState.accounts[w.slot];
    const seqNum = dispatched;

    const p = (async () => {
      try {
        const r = await submitSingleAgentClaim(w, rec, px, seqNum % 997);

        if (r.outcome === 'accepted') {
          rec.status = 'claimed';
          rec.txHash = r.txHash;
          rec.claimedAt = new Date().toISOString();
          rec.viaSubnet24 = px.subnet24;
          rec.pendingNonce = null;
          rec.lastError = null;
          if (Number(rec.freeFlop) < Number(r.amount || 1)) rec.freeFlop = String(r.amount || 1);
          pool.recordGrant(px, perClient);
          pool.saveState();
          saveClaimsState(claimsState);
          acceptedCount++;
          log('CLAIM_OK', `${w.slot} (${w.ss58}) +${r.amount} FLOP`, { tx: r.txHash.slice(0, 18) + '...', subnet: px.subnet24, totalAcceptedInRound: acceptedCount });
        } else if (r.outcome === 'queue_busy') {
          // Faucet queue momentarily full (503 Retry-After:1) — preserve pendingNonce for idempotency, do NOT stop or penalize IP!
          rec.pendingNonce = /retry with the same nonce/i.test(String(r.rawError || '')) ? r.nonce : null;
          rec.lastError = 'faucet_queue_busy';
          busyCount++;
        } else if (r.outcome === 'gate_closed' || r.outcome === 'faucet_busy') {
          rec.lastError = r.reason;
          if (!rec.pendingNonce) rec.status = 'unclaimed';
          stopReason = r.outcome;
          log(r.outcome === 'gate_closed' ? 'GATE_CLOSED' : 'FAUCET_BUSY', `Faucet ${r.outcome} (${r.reason}); pausing round to protect clean IPs.`);
        } else if (r.outcome === 'subnet_limit') {
          const cd = r.retryAfterSeconds ?? perClient.ipCooldownSeconds ?? 86400;
          pool.recordCooldownSubnet(px, cd, r.reason);
          pool.saveState();
          rec.lastError = `subnet24_limit:${px.subnet24}`;
          subnet429Count++;
          log('SUBNET_429', `/24 subnet ${px.subnet24} hit limit; cooling entire /24 for ${cd}s`, { reason: r.reason });
        } else if (r.outcome === 'ip_limit') {
          const cd = r.retryAfterSeconds ?? perClient.ipCooldownSeconds ?? 86400;
          pool.recordCooldownIp(px, cd, r.reason);
          pool.saveState();
          rec.lastError = `ip_limit:${cd}s`;
          ip429Count++;
          log('IP_429', `${px.label} hit IP limit; Retry-After cooldown=${cd}s`, { reason: r.reason });
          if (r.reason === 'http_429' && cd >= 3550 && cd <= 3605) {
            minIpSpacingMs = Math.min(95_000, minIpSpacingMs + 10_000);
            paceMs = Math.min(550, paceMs + 60);
            log('WAF_BRAKE', `Fresh CF 3600s 429 detected; auto-backing off to pace=${paceMs}ms, minIpSpacing=${minIpSpacingMs/1000}s`);
          }
        } else if (r.outcome === 'wallet_already_claimed') {
          rec.status = 'claimed';
          rec.pendingNonce = null;
          rec.lastError = r.reason;
          saveClaimsState(claimsState);
          log('INFO', `${w.slot} reported already claimed/cooldown (${r.reason})`);
        } else if (r.outcome === 'fatal_request') {
          rec.lastError = r.rawError;
          if (/nonce|stale|expired|timestamp/i.test(String(r.rawError || ''))) {
            rec.pendingNonce = null;
            log('WARN', `Refreshing stale nonce on ${w.slot}: ${r.rawError}`);
          } else {
            stopReason = 'fatal_request';
            log('ERROR', `Fatal claim request error on ${w.slot}: ${r.rawError}`);
          }
        } else if (r.outcome === 'network_unknown' || r.outcome === 'unknown') {
          if (r.outcome === 'network_unknown' && /ECONNREFUSED|ECONNRESET|EHOSTUNREACH|UND_ERR_CONNECT|407/i.test(r.reason + ' ' + r.rawError)) {
            pool.recordNetworkError(px);
            pool.saveState();
          }
          rec.status = 'unknown_pending';
          rec.pendingNonce = r.nonce;
          rec.lastError = `${r.reason}: ${r.rawError}`;
          netErrCount++;
        } else {
          const cd = r.retryAfterSeconds ?? 600;
          pool.recordCooldownIp(px, cd, r.reason);
          pool.saveState();
          rec.lastError = r.rawError;
        }
      } finally {
        busyWallets.delete(w.slot);
        busyIps.delete(px.ip);
      }
    })();

    inFlight.add(p);
    p.finally(() => inFlight.delete(p));

    if (Date.now() - lastSummaryLog >= 30_000) {
      lastSummaryLog = Date.now();
      log('HARVEST_TICK', `Round progress`, { dispatched, acceptedCount, busyCount, ip429Count, subnet429Count, netErrCount, inFlight: inFlight.size });
    }

    await sleep(paceMs);
  }

  await Promise.allSettled(Array.from(inFlight));
  pool.saveState();
  saveClaimsState(claimsState);

  log('ROUND_DONE', `Harvest round finished (${stopReason})`, {
    dispatched,
    acceptedCount,
    busyCount,
    ip429Count,
    subnet429Count,
    netErrCount,
  });

  return {
    totalAcceptedInBurst: acceptedCount,
    gateClosed: stopReason === 'gate_closed' || stopReason === 'faucet_busy',
    fatalAbort: stopReason === 'fatal_request',
    stopReason,
  };
}

async function main() {
  await cryptoWaitReady();
  const targetCount = Number(argVal('target', '500'));
  const concurrency = Number(argVal('concurrency', '12'));
  const includeDirect = !hasFlag('no-direct');
  const once = hasFlag('once');
  const probeSign = hasFlag('probe-sign');

  const kr = new Keyring({ type: 'ed25519', ss58Format: 42 });
  const wallets = loadWalletsWithPairs(kr);
  const claimsState = loadClaimsState(wallets);

  log('INIT', `Loaded ${wallets.length} Ed25519 wallets (target=${targetCount}, includeDirect=${includeDirect})`);

  // Sync Webshare -> proxies.txt at startup if key exists
  try {
    const syncRes = await syncWebshareToProxiesTxt();
    if (syncRes.synced) log('PROXY_SYNC', `Synced ${syncRes.count} valid proxies from Webshare -> proxies.txt`);
  } catch (e) {
    log('WARN', `Webshare auto-sync skipped: ${e.message}`);
  }

  const pool = new ProxyPool({ includeDirect });
  log('POOL', 'Proxy pool initialized', pool.summary());

  // Verify faucet /chain genesis with retry if origin is lagging
  for (;;) {
    try {
      const chainInfo = await fetchFaucetChain();
      log('CHAIN', `Verified faucet genesis (${chainInfo.chain})`, { genesisHash: chainInfo.genesisHash });
      break;
    } catch (e) {
      log('WARN', `Faucet /chain lagging (${e.message}); retrying in 15s...`);
      await sleep(15_000);
    }
  }

  // Reconcile on-chain balances on startup
  try {
    const sync = await syncBalancesFromChain(wallets, claimsState);
    log('RPC_SYNC', 'Initial on-chain balance check complete', sync);
  } catch (e) {
    log('WARN', `Initial RPC sync warning: ${e.message}`);
  }

  if (probeSign) {
    // Test 1 live signed D10 request through 1 proxy while closed/open to prove signature + proxy path works end-to-end
    const w0 = wallets[0];
    const rec0 = claimsState.accounts[w0.slot];
    const wave = pool.selectStaggeredWave({ ipGrantsPerDay: 3, ipRangeGrantsPerDay: 20, ipCooldownSeconds: 86400 }, 3);
    const px = wave.find(p => !p.isDirect) || wave[0];
    if (!px) throw new Error('No proxy available for --probe-sign');
    log('PROBE', `Sending signed D10 claim probe for ${w0.slot} (${w0.ss58}) via ${px.subnet24} (${px.label})`);
    const probeRes = await submitSingleAgentClaim(w0, rec0, px, 0);
    if (probeRes.outcome === 'accepted') {
      rec0.status = 'claimed';
      rec0.txHash = probeRes.txHash;
      rec0.claimedAt = new Date().toISOString();
      rec0.viaSubnet24 = px.subnet24;
      pool.recordGrant(px);
      pool.saveState();
      saveClaimsState(claimsState);
    } else if (probeRes.outcome === 'ip_limit') {
      pool.recordCooldownIp(px, probeRes.retryAfterSeconds ?? 86400, probeRes.reason);
      pool.saveState();
    } else if (probeRes.outcome === 'subnet_limit') {
      pool.recordCooldownSubnet(px, probeRes.retryAfterSeconds ?? 86400, probeRes.reason);
      pool.saveState();
    }
    log('PROBE_RESULT', 'Probe finished (expect gate_closed when daily_cap_reached, NEVER fatal_request/signature_invalid)', probeRes);
    return;
  }

  let prewarmedForNextFreeAt = null;
  let indexerLagging = false;
  let lastRpcSyncMs = Date.now();

  for (;;) {
    const claimedCount = Object.values(claimsState.accounts).filter(a => a.status === 'claimed').length;
    if (claimedCount >= targetCount) {
      log('DONE', `All ${claimedCount}/${targetCount} wallets have claimed their 10 FLOP! Auto-stopping sniper.`);
      writeDaemonSnapshot({ state: 'completed', claimedCount, targetCount });
      break;
    }

    let limits;
    try {
      limits = await fetchFaucetLimits();
    } catch (e) {
      log('WARN', `/limits poll failed: ${e.message}; retrying in 15s`);
      await sleep(15_000);
      if (once) break;
      continue;
    }

    const faucet = limits?.faucet || {};
    const status = faucet.status || 'unknown';
    const nextFreeAt = faucet.dailyCap?.nextFreeAt || null;
    const remainingFlop = faucet.dailyCap?.remainingFlop || '0';
    const perClient = faucet.perClient || { ipGrantsPerDay: 3, ipRangeGrantsPerDay: 20, ipCooldownSeconds: 86400 };
    const nextFreeMs = nextFreeAt ? Date.parse(nextFreeAt) : NaN;
    const secToOpen = Number.isFinite(nextFreeMs) ? Math.round((nextFreeMs - Date.now()) / 1000) : null;

    const poolSum = pool.summary(perClient);

    // Gate is OPEN! Zero-delay fire (with 1-request canary probe when recovering from indexer_unavailable)!
    if (status === 'open') {
      if (indexerLagging) {
        const canaryWallet = wallets.find(w => claimsState.accounts[w.slot].status !== 'claimed');
        const canaryWave = pool.selectStaggeredWave(perClient, 1);
        if (canaryWallet && canaryWave.length > 0) {
          const rec = claimsState.accounts[canaryWallet.slot];
          const px = canaryWave[0];
          const cr = await submitSingleAgentClaim(canaryWallet, rec, px, 0);
          if (cr.outcome === 'faucet_busy' || cr.outcome === 'network_unknown' || cr.outcome === 'unknown') {
            if (cr.outcome === 'network_unknown' || cr.outcome === 'unknown') {
              rec.status = 'unknown_pending';
              rec.pendingNonce = cr.nonce;
              saveClaimsState(claimsState);
            }
            writeDaemonSnapshot({ state: 'waiting_indexer_recovery', status, remainingFlop, lastCanary: cr.reason, claimedCount, targetCount, pool: poolSum });
            log('CANARY_WAIT', `Faucet open (rem=${remainingFlop}) but backend still lagging (${cr.reason}); re-probing with 1 canary in 30s...`);
            if (once) break;
            await sleep(30_000);
            continue;
          }
          // Canary got through to live claim logic! Handle result and unleash full burst!
          indexerLagging = false;
          if (cr.outcome === 'accepted') {
            rec.status = 'claimed';
            rec.txHash = cr.txHash;
            rec.claimedAt = new Date().toISOString();
            rec.viaSubnet24 = px.subnet24;
            rec.pendingNonce = null;
            if (Number(rec.freeFlop) < Number(cr.amount || 1)) rec.freeFlop = String(cr.amount || 1);
            pool.recordGrant(px, perClient);
            pool.saveState();
            saveClaimsState(claimsState);
            log('CLAIM_OK', `[CANARY] ${canaryWallet.slot} (${canaryWallet.ss58}) +${cr.amount} FLOP — Indexer recovered! Unleashing full wave!`, { tx: cr.txHash.slice(0, 18) + '...' });
          } else if (cr.outcome === 'subnet_limit') {
            pool.recordCooldownSubnet(px, cr.retryAfterSeconds ?? 86400, cr.reason);
            pool.saveState();
          } else if (cr.outcome === 'ip_limit') {
            pool.recordCooldownIp(px, cr.retryAfterSeconds ?? 86400, cr.reason);
            pool.saveState();
          }
        }
      }

      log('FIRE', `GATE IS OPEN! remainingFlop=${remainingFlop} claimed=${claimedCount}/${targetCount}`, poolSum);
      writeDaemonSnapshot({ state: 'harvesting', status, remainingFlop, claimedCount, targetCount, pool: poolSum });

      const burst = await harvestGateOpen({
        wallets,
        claimsState,
        pool,
        limits,
        targetCount,
        concurrency,
      });

      if (burst.stopReason === 'faucet_busy') {
        indexerLagging = true;
      } else {
        indexerLagging = false;
      }

      if (burst.totalAcceptedInBurst > 0 || Date.now() - lastRpcSyncMs >= 1_200_000) {
        try {
          const sync = await syncBalancesFromChain(wallets, claimsState);
          lastRpcSyncMs = Date.now();
          log('RPC_SYNC', 'Post-harvest on-chain reconciliation complete', sync);
        } catch (e) {
          log('WARN', `Post-harvest RPC sync failed: ${e.message}`);
        }
      }

      if (once) break;
      if (burst.stopReason === 'round_limit') await sleep(2_000);
      else if (burst.stopReason === 'pool_exhausted') await sleep(60_000);
      else await sleep(20_000);
      continue;
    }

    // Pre-warm 5 minutes before gate opens: refresh Webshare proxies + reload proxies.txt + reconcile balances
    if (secToOpen !== null && secToOpen <= 300 && secToOpen > 20 && prewarmedForNextFreeAt !== nextFreeAt) {
      prewarmedForNextFreeAt = nextFreeAt;
      log('PREWARM', `T-${secToOpen}s before gate open (${nextFreeAt}): refreshing proxy pool & syncing balances...`);
      try {
        await syncWebshareToProxiesTxt();
        pool.reloadProxiesFile();
        await syncBalancesFromChain(wallets, claimsState);
        log('PREWARM_OK', 'Pre-warm ready', pool.summary(perClient));
      } catch (e) {
        log('WARN', `Pre-warm warning: ${e.message}`);
      }
    } else {
      // Hot-reload manual proxies.txt edits on every tick
      pool.reloadProxiesFile();
    }

    // Variable-frequency cadence:
    //   Normal (> 180s): 60s
    //   T-3m (30s < sec <= 180s): 15s
    //   Final 30s & 60s grace past nextFreeAt (-60s <= sec <= 30s): 3s (1.5s around -5..+15s)
    let sleepMs = 60_000;
    let gear = 'normal_60s';
    if (secToOpen !== null) {
      if (secToOpen >= -15 && secToOpen <= 10) {
        sleepMs = 1_500;
        gear = 'hyper_1.5s';
      } else if (secToOpen >= -60 && secToOpen <= 30) {
        sleepMs = 3_000;
        gear = 'sniper_3s';
      } else if (secToOpen > 30 && secToOpen <= 180) {
        sleepMs = 15_000;
        gear = 'ready_15s';
      } else if (secToOpen > 180 && secToOpen < 240) {
        // Align wakeup neatly into the 180s window instead of overshooting
        sleepMs = Math.max(5_000, (secToOpen - 178) * 1000);
        gear = 'align_180s';
      }
    }

    writeDaemonSnapshot({
      state: 'watching',
      gear,
      faucetStatus: status,
      nextFreeAt,
      secToOpen,
      remainingFlop,
      perClient,
      claimedCount,
      targetCount,
      pool: poolSum,
    });

    if (gear !== 'sniper_3s' && gear !== 'hyper_1.5s') {
      log('WATCH', `status=${status} nextFreeAt=${nextFreeAt} (T${secToOpen !== null && secToOpen >= 0 ? '-' : '+'}${Math.abs(secToOpen ?? 0)}s) gear=${gear} claimed=${claimedCount}/${targetCount} eligibleIps=${poolSum.eligibleIps}/${poolSum.totalIps} (/24=${poolSum.eligibleSubnets24})`);
    } else {
      log('SNIPE_WAIT', `T${secToOpen >= 0 ? '-' : '+'}${Math.abs(secToOpen)}s status=${status} rem=${remainingFlop} nextSleep=${sleepMs}ms`);
    }

    if (once) break;
    await sleep(sleepMs);
  }
}

main().catch(err => {
  log('FATAL', err?.stack || String(err));
  process.exit(1);
});
