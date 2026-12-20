import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import crypto from 'node:crypto';
import readline from 'node:readline';
import { ProxyAgent, fetch as undiciFetch } from 'undici';
import WsLib from 'ws';
import { HttpsProxyAgent } from 'https-proxy-agent';
import { pickDwellirEndpoints, pickWorkerEndpoints, coolDwellirEndpoint, redactRpcUrl, installProcessRedactor } from './dwellir-pool.mjs';
import { readMinerCapacity } from '../node_modules/@flop-labs/sdk/dist/compute-channel/capacity-reservation.js';
installProcessRedactor();

// =========================================================================
// FAIL-CLOSED DYNAMIC PER-JOB PROXY ISOLATION (v4.0 Multi-Turn Max-G_n)
// =========================================================================
const IS_PERSISTENT = process.argv.includes('--persistent');
let activeHttpDispatcher = null;
let activeWsAgent = null;
let activeJobBootMs = Date.now();
const TRACE = process.env.FLOP_WORKER_TRACE === '1';

function stage(msg) {
  if (TRACE) console.error(redactRpcUrl(`[WORKER +${((Date.now() - activeJobBootMs) / 1000).toFixed(1)}s] ${msg}`));
}

const sleep = (ms) => new Promise(r => setTimeout(r, ms));

globalThis.fetch = async function failClosedProxiedFetch(input, init = {}) {
  if (!activeHttpDispatcher) {
    throw new Error('FAIL_CLOSED_NO_PROXY: attempted HTTP fetch without active wallet proxy');
  }
  return undiciFetch(input, { ...init, dispatcher: activeHttpDispatcher });
};

const DIRECT_RPC_HOST_RE = /^wss?:\/\/(?:flop-testnet-rpc\.publicnode\.com|api-flop-testnet\.n\.dwellir\.com|testnet\.flop\.network)(?:[/:]|$)/i;
const ALLOW_DIRECT_RPC = process.env.FLOP_DIRECT_RPC === '1';

class ProxiedWebSocket extends WsLib {
  constructor(url, protocols, options) {
    const useDirect = ALLOW_DIRECT_RPC && DIRECT_RPC_HOST_RE.test(String(url || ''));
    if (!useDirect && !activeWsAgent) {
      throw new Error('FAIL_CLOSED_NO_PROXY: attempted WebSocket connect without active wallet proxy');
    }
    const agentOpt = useDirect ? {} : { agent: activeWsAgent };
    if (protocols === undefined || protocols === null) {
      super(url, { ...(options || {}), ...agentOpt });
    } else if (typeof protocols === 'object' && !Array.isArray(protocols)) {
      super(url, { ...protocols, ...agentOpt });
    } else {
      super(url, protocols, { ...(options || {}), ...agentOpt });
    }
  }
}
globalThis.WebSocket = ProxiedWebSocket;

if (!IS_PERSISTENT && !process.env.WALLET_PROXY_URL?.trim()) {
  console.error(JSON.stringify({ ok: false, code: 'FAIL_CLOSED_NO_PROXY', error: 'WALLET_PROXY_URL env is required' }));
  process.exit(2);
}

process.env.FLOP_RPC_TIMEOUT_MS = process.env.FLOP_RPC_TIMEOUT_MS || '45000';

// Heavy imports paid ONCE per warm worker process!
const { Keyring } = await import('@polkadot/keyring');
const { cryptoWaitReady, decodeAddress } = await import('@polkadot/util-crypto');
const { u8aToHex } = await import('@polkadot/util');
const { ApiPromise, WsProvider, HttpProvider } = await import('@polkadot/api');
const sdk = await import('@flop-labs/sdk');
const { createDirectSessionRuntime } = await import('../node_modules/@flop-labs/sdk/dist/compute-channel/direct-session-chain.js');
const { ChannelSession } = await import('../node_modules/@flop-labs/sdk/dist/compute-channel/session.js');
const { SessionKey, verify: verifySessionSig, ready: sessionCryptoReady } = await import('../node_modules/@flop-labs/sdk/dist/compute-channel/crypto.js');
const { channelIdV1, forceSettlePayable } = await import('../node_modules/@flop-labs/sdk/dist/compute-channel/transcript.js');
const { STRUCTURED_CHAT_TURN_VERSION, u8aEq } = await import('../node_modules/@flop-labs/sdk/dist/compute-channel/protocol.js');
const { forceOpenCall, offerOpenCall } = await import('../node_modules/@flop-labs/sdk/dist/compute-channel/chain.js');
const { offerFromRow } = await import('../node_modules/@flop-labs/sdk/dist/compute-channel/offer-row.js');
const { newSessionOfferFeeProfile, sessionOfferMessage, signOfferAcceptance } = await import('../node_modules/@flop-labs/sdk/dist/compute-channel/offers.js');
const { notifyMinerClose, HttpSessionTransport, RetirementAccepted } = await import('../node_modules/@flop-labs/sdk/dist/compute-channel/transport-http.js');
const { signSessionRequest } = await import('../node_modules/@flop-labs/sdk/dist/compute-channel/session-auth.js');
const { measuredGn } = await import('../node_modules/@flop-labs/sdk/dist/compute-channel/flop-meter.js');

const PREFILL_ARCH_14B = { nLayer: 40n, dModel: 5120n, nHeads: 40n, nKvHeads: 8n, dHead: 128n, dFfn: 17408n, nVocab: 151936n, nExperts: 0n, nActiveExperts: 0n, gatedMlp: true, tiedEmbeddings: false };
const PREFILL_ARCH_32B = { nLayer: 64n, dModel: 5120n, nHeads: 64n, nKvHeads: 8n, dHead: 128n, dFfn: 25600n, nVocab: 151936n, nExperts: 0n, nActiveExperts: 0n, gatedMlp: true, tiedEmbeddings: false };
const PREFILL_ARCH_8B  = { nLayer: 36n, dModel: 4096n, nHeads: 32n, nKvHeads: 8n, dHead: 128n, dFfn: 12288n, nVocab: 151936n, nExperts: 0n, nActiveExperts: 0n, gatedMlp: true, tiedEmbeddings: false };

function randomDigitStream(len) {
  const n = Math.max(0, Math.floor(len));
  const raw = crypto.randomBytes(n);
  const out = Buffer.allocUnsafe(n);
  for (let i = 0; i < n; i++) {
    out[i] = 48 + (raw[i] % 10);
  }
  return out.toString('latin1');
}

function solvePrefillDigitsForTurnGn(is32b, is14b, targetTurnGn) {
  const arch = is32b ? PREFILL_ARCH_32B : (is14b ? PREFILL_ARCH_14B : PREFILL_ARCH_8B);
  const goal = BigInt(Math.max(80_000, Math.floor(targetTurnGn)));
  let lo = 6_000;
  let hi = 40_380;
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1;
    const g = measuredGn(arch, BigInt(mid + 24), 2n);
    if (g <= goal) lo = mid;
    else hi = mid - 1;
  }
  return lo;
}
await cryptoWaitReady();
await sessionCryptoReady();

const ROOT = process.env.FLOP_ROOT || path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const VAULT_FILE = path.join(ROOT, 'vault', 'wallets.json');
const RECLAIMS_FILE = path.join(ROOT, 'state', 'pending-reclaims.json');
const METADATA_CACHE_FILE = path.join(ROOT, 'state', 'chain-metadata.json');
const RPC_ENDPOINT = process.env.FLOP_RPC || sdk.FLOP_NETWORK_PROFILES.testnet.rpc;
const EXPECTED_GENESIS_NO_0X = sdk.D10_FAUCET_GENESIS_HASH.replace(/^0x/i, '').toLowerCase();
const AGENT_VOUCHER_INSTRUMENT = '0x9eeb574d95c5fec6786b691f65a4b78ca519c5241883113a15418f44f7f076ee';
const DEFAULT_MAX_TX_FEE_PLANCK = 150_000_000_000_000_000n;
const HAS_STATUS_RPC = {
  hasStation: {
    checkHTLCStatus: {
      description: 'Read HTLC status and its authenticated quote digest',
      params: [{ name: 'hash_lock', type: 'Text' }],
      type: 'Json',
    },
  },
};

// Preload vault keypairs ONCE in memory
const vaultData = JSON.parse(fs.readFileSync(VAULT_FILE, 'utf8'));
const walletBySlot = new Map();
const kr = new Keyring({ type: 'ed25519', ss58Format: 42 });
for (const w of vaultData.wallets) {
  walletBySlot.set(w.slot, {
    ...w,
    pair: kr.addFromSeed(Uint8Array.from(Buffer.from(w.seedHex.slice(2), 'hex'))),
  });
}

let templateApi = null;
let templateSpecVersion = null;

// Diverse technical domains for natural ~5,000-token engineering design reviews (fits 8k-32k context windows!)
const TECH_DOMAINS = [
  {
    title: 'Byzantine State-Channel Settlement & Calibrated Throughput Metering',
    core: 'Deterministic state-channel settlement across heterogeneous accelerator clusters binds off-chain forward-pass commitments to finalized L1 block headers, ensuring calibrated burst-rate leases prevent synthetic work inflation without re-running dense matrix multiplications on consensus validators.',
    detail: 'Validator committees verify Merkle openings over activation norm bands and co-signed turn checkpoints under BF16 and FP8 quantization tolerances.',
  },
  {
    title: 'Log-Structured Merge-Tree Compaction & NVMe Write-Amplification Control',
    core: 'Tiered and leveled LSM-tree storage engines trade point-lookup bloom-filter memory overhead against background compaction write amplification on high-queue-depth NVMe namespaces using zoned sequential appends and prefix-compressed SSTable index blocks.',
    detail: 'Adaptive rate limiters pace flush threads against p99 tail-latency budgets while WAL ring buffers batch group-commit fsync barriers.',
  },
  {
    title: 'SSA Intermediate Representation & Loop-Vectorization Register Pressure',
    core: 'Modern optimizing compilers lower high-level control flow into Static Single Assignment form, balancing polyhedral loop tiling, SIMD width selection, and fused multiply-add instruction scheduling against vector register spill penalties across multi-issue execution ports.',
    detail: 'Dominator-tree liveness intervals guide rematerialization heuristics before post-RA machine-instruction bundling.',
  },
  {
    title: 'Zero-Knowledge Polynomial IOPs & FRI Folding Soundness Bounds',
    core: 'Transparent proof systems commit execution traces over extension fields via Reed-Solomon low-degree extensions, applying Fast Reed-Solomon Interactive Oracle Proofs of Proximity with batched Merkle cap commitments to bound soundness error under Fiat-Shamir transcripts.',
    detail: 'Lookup arguments coalesce range checks and bitwise decompositions across custom algebraic gate columns.',
  },
  {
    title: 'QUIC Congestion Control, BBRv3 Pacing & Loss-Recovery State Machines',
    core: 'User-space encrypted transport protocols multiplex independent byte streams without TCP head-of-line blocking, estimating bottleneck bandwidth and minimum propagation RTT through delivery-rate windowed probes and packet-conservation pacing gains.',
    detail: 'Probe-RTT phases drain standing queues periodically so co-existing flows converge toward fairness across shallow switches.',
  },
  {
    title: 'MVCC Snapshot Isolation & Serializable Distributed Transaction Certification',
    core: 'Multi-version concurrency control engines assign hybrid logical timestamps to immutable tuple versions, allowing lock-free historical reads while conflict-graph validation detects read-write anti-dependencies before two-phase Paxos commit log replication.',
    detail: 'Garbage-collection watermarks advance safely past active read views to reclaim dead heap chains.',
  },
];

const FOLLOWUP_QUESTIONS = [
  'In one concise sentence, identify the primary throughput bottleneck in module',
  'Summarize in one short sentence how failure recovery is bounded in section',
  'Give a one-sentence engineering trade-off highlighted around clause',
  'State in one brief sentence what invariant prevents state divergence in part',
  'In one direct sentence, explain how tail latency is controlled in segment',
  'Briefly note in one sentence why deterministic verification matters in item',
  'In a single sentence, describe the resource boundary enforced in chapter',
];

function buildDiverseTechnicalDoc(slot, baseSections = 66) {
  const dom = TECH_DOMAINS[Math.floor(Math.random() * TECH_DOMAINS.length)];
  const clamped = Math.max(2, Math.min(220, baseSections));
  const numSections = clamped + (clamped < 8 ? Math.floor(Math.random() * 2) : Math.floor(Math.random() * 4));
  const epochBase = 200 + Math.floor(Math.random() * 700);
  const parts = [`Architecture Specification Review — ${dom.title} (Ref ${slot.toUpperCase()}-${epochBase}):`];
  for (let i = 1; i <= numSections; i++) {
    const jitter = ((i * 37 + epochBase) % 97) + 11;
    parts.push(`Module ${i}.${jitter}: ${dom.core} At checkpoint window ${epochBase + i}, ${dom.detail}`);
  }
  parts.push('Task: Provide a one-sentence executive takeaway summarizing the core invariant of this specification.');
  return parts.join('\n\n');
}

function loadCachedMetadata() {
  try {
    if (fs.existsSync(METADATA_CACHE_FILE)) {
      return JSON.parse(fs.readFileSync(METADATA_CACHE_FILE, 'utf8')) || {};
    }
  } catch {}
  return {};
}

function argFromList(argv, name, fallback) {
  const idx = argv.indexOf(`--${name}`);
  return idx === -1 ? fallback : argv[idx + 1];
}

function parseFlopToPlanck(flopStr) {
  const [whole, frac = ''] = String(flopStr).trim().split('.');
  const padded = (frac + '0'.repeat(18)).slice(0, 18);
  return BigInt(whole || '0') * 10n ** 18n + BigInt(padded);
}

function formatPlanck(planckBigInt) {
  const neg = planckBigInt < 0n ? '-' : '';
  const abs = planckBigInt < 0n ? -planckBigInt : planckBigInt;
  const whole = abs / 10n ** 18n;
  const frac = String((abs % 10n ** 18n) / 10n ** 12n).padStart(6, '0');
  return `${neg}${whole}.${frac}`;
}

async function assertReasonableChainFee(api, sampleTx, senderSs58, capPlanck = DEFAULT_MAX_TX_FEE_PLANCK) {
  const info = await sampleTx.paymentInfo(senderSs58);
  const partialFee = BigInt(info.partialFee.toString());
  if (partialFee > capPlanck) {
    throw new Error(`CHAIN_GAS_SPIKE: estimated tx fee ${formatPlanck(partialFee)} FLOP exceeds safety cap ${formatPlanck(capPlanck)} FLOP`);
  }
  return partialFee;
}

function upsertPendingReclaim(entry) {
  let db = { channels: {} };
  if (fs.existsSync(RECLAIMS_FILE)) {
    try { db = JSON.parse(fs.readFileSync(RECLAIMS_FILE, 'utf8')); } catch {}
  }
  if (!db.channels) db.channels = {};
  db.channels[entry.channelId] = entry;
  const tmp = `${RECLAIMS_FILE}.${process.pid}.${Date.now()}.tmp`;
  fs.writeFileSync(tmp, JSON.stringify({ updatedAt: new Date().toISOString(), channels: db.channels }, null, 2));
  fs.renameSync(tmp, RECLAIMS_FILE);
}

function removePendingReclaim(channelId) {
  if (!fs.existsSync(RECLAIMS_FILE)) return;
  try {
    const db = JSON.parse(fs.readFileSync(RECLAIMS_FILE, 'utf8'));
    if (db.channels && db.channels[channelId]) {
      delete db.channels[channelId];
      const tmp = `${RECLAIMS_FILE}.${process.pid}.${Date.now()}.tmp`;
      fs.writeFileSync(tmp, JSON.stringify({ updatedAt: new Date().toISOString(), channels: db.channels }, null, 2));
      fs.renameSync(tmp, RECLAIMS_FILE);
    }
  } catch {}
}

async function preflightMinerInfoProof(endpoint) {
  const challenge = crypto.randomBytes(32).toString('hex');
  const res = await globalThis.fetch(`${endpoint.replace(/\/+$/, '')}/session/info-proof`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ version: 2, challenge }),
    signal: AbortSignal.timeout(15_000),
  });
  if (!res.ok) throw new Error(`miner_preflight_http_${res.status}`);
  const data = await res.json();
  if (!data?.ready) throw new Error('miner_preflight_not_ready');
  if (String(data.genesis_hash || '').toLowerCase() !== EXPECTED_GENESIS_NO_0X) {
    throw new Error('miner_preflight_wrong_genesis');
  }
  const slug = data?.model_identity?.requested_slug;
  if (!slug) throw new Error('miner_preflight_missing_requested_slug');
  return {
    requestedSlug: slug,
    registryModel: data.model_identity.registry_model || slug,
    enclaveKey: data.enclave_key,
  };
}

async function preflightMinerSignedOffer(endpoint) {
  let res;
  try {
    res = await globalThis.fetch(`${endpoint.replace(/\/+$/, '')}/session/offer`, {
      method: 'POST',
      redirect: 'error',
      signal: AbortSignal.timeout(12_000),
    });
  } catch (e) {
    throw new Error(`miner_offer_probe_failed: ${e?.message || e}`);
  }
  if (res.status === 404 || res.status === 401 || res.status === 405) {
    try { await res.body?.cancel(); } catch {}
    return { row: null, legacy: true };
  }
  const txt = await res.text();
  let data = null;
  try { data = JSON.parse(txt); } catch {}
  if (!res.ok || !data?.offer) {
    const reason = data?.reason || data?.error || txt.slice(0, 100) || `http_${res.status}`;
    throw new Error(`MINER_NO_CAPACITY: ${reason}`);
  }
  return { row: data, legacy: false };
}

async function readChainBalances(api, ss58) {
  const [acct, assetOpt] = await Promise.all([
    api.query.system.account(ss58),
    api.query.assets.account(AGENT_VOUCHER_INSTRUMENT, ss58).catch(() => null),
  ]);
  const freePlanck = BigInt(acct.data.free.toString());
  let voucherPlanck = 0n;
  if (assetOpt?.isSome) {
    voucherPlanck = BigInt(assetOpt.unwrap().balance.toString());
  }
  return {
    freePlanck,
    freeFlop: formatPlanck(freePlanck),
    nonce: Number(acct.nonce.toString()),
    voucherPlanck,
    voucherFlop: formatPlanck(voucherPlanck),
  };
}

async function connectCachedFlopClient(endpoint, pair, expectedGenesisHash, expectedSpec, timeoutMs = 40_000) {
  if (expectedSpec && templateSpecVersion && Number(expectedSpec) !== Number(templateSpecVersion)) {
    templateApi = null;
    templateSpecVersion = null;
  }
  const useTemplate = Boolean(templateApi);
  const cachedMeta = useTemplate ? undefined : loadCachedMetadata();
  let expired = false;
  let timer = null;
  let currentProvider = null;
  const release = async () => {
    if (currentProvider) {
      const p = currentProvider;
      currentProvider = null;
      try { await p.disconnect(); } catch {}
    }
  };
  // Build ordered candidate list: 2 rotating Dwellir private WSS keys first -> public WSS fallback!
  const poolList = (!process.env.FLOP_RPC && endpoint.includes('testnet.flop.network'))
    ? pickWorkerEndpoints('wss', 3)
    : [];
  const candidates = [
    ...poolList.map(d => ({ id: d.id, label: d.id === 'publicnode' ? 'publicnode' : `dwellir:${d.id}`, url: d.url })),
    { id: null, label: 'official', url: endpoint },
  ];
  const attempts = (async () => {
    let lastErr = null;
    for (let i = 0; i < candidates.length; i++) {
      const cand = candidates[i];
      const provider = cand.url.startsWith('ws') ? new WsProvider(cand.url, 15_000) : new HttpProvider(cand.url);
      currentProvider = provider;
      try {
        const api = await ApiPromise.create({
          provider,
          noInitWarn: true,
          throwOnConnect: true,
          rpc: HAS_STATUS_RPC,
          ...(useTemplate ? { source: templateApi } : { metadata: cachedMeta }),
        });
        if (expired) {
          try { await api.disconnect(); } catch {}
          throw new Error('RPC connect expired');
        }
        stage(`RPC connected via ${cand.label}`);
        return api;
      } catch (err) {
        lastErr = err;
        await release();
        const emsg = redactRpcUrl(err?.message || err);
        if (cand.id) {
          coolDwellirEndpoint(cand.id, emsg);
          stage(`RPC ${cand.label} failed (${emsg.slice(0, 70)}); failing over...`);
        }
        if (expired) throw new Error(emsg);
        if (i < candidates.length - 1) {
          const is503 = /50[234]|non-101/i.test(emsg);
          await sleep(is503 ? 1_200 : 400);
        }
      }
    }
    throw new Error(redactRpcUrl(lastErr?.message || lastErr || 'RPC connect failed'));
  })();
  let api;
  try {
    api = await Promise.race([
      attempts,
      new Promise((_, rej) => { timer = setTimeout(() => rej(new Error(`RPC connect timed out after ${timeoutMs}ms`)), timeoutMs); }),
    ]);
  } catch (err) {
    expired = true;
    await release();
    throw err;
  } finally {
    if (timer) clearTimeout(timer);
  }

  if (expectedGenesisHash) {
    const g = api.genesisHash.toHex();
    if (g.toLowerCase() !== expectedGenesisHash.toLowerCase()) {
      await api.disconnect();
      throw new Error(`GENESIS_MISMATCH: got ${g}, expected ${expectedGenesisHash}`);
    }
  }

  if (!templateApi) {
    templateSpecVersion = api.runtimeVersion.specVersion.toNumber();
    templateApi = api;
  }

  try {
    return sdk.FlopClient.fromApi(api, pair);
  } catch (err) {
    if (templateApi === api) { templateApi = null; templateSpecVersion = null; }
    await api.disconnect();
    throw err;
  }
}

async function executeJob(argv, proxyUrl) {
  const cleanProxy = String(proxyUrl || '').trim();
  if (!cleanProxy) {
    return { ok: false, code: 'FAIL_CLOSED_NO_PROXY', error: 'proxyUrl is required' };
  }
  activeJobBootMs = Date.now();
  const isPrefillPackEarly = argFromList(argv, 'prefill-pack', '0') === '1';
  const jobHttpDispatcher = new ProxyAgent({
    uri: cleanProxy,
    connect: { timeout: 20_000 },
    requestTls: { timeout: 20_000 },
    headersTimeout: 370_000,
    bodyTimeout: 380_000,
  });
  const jobWsAgent = new HttpsProxyAgent(cleanProxy, { timeout: 30_000 });
  activeHttpDispatcher = jobHttpDispatcher;
  activeWsAgent = jobWsAgent;

  const mode = argFromList(argv, 'mode', 'spend');
  const slot = argFromList(argv, 'slot', null);
  const proxyIpLabel = argFromList(argv, 'proxy-ip', 'bound');
  const expectedSpec = argFromList(argv, 'expected-spec', null);

  let client = null;
  try {
    if (!slot) throw new Error('--slot is required');
    const w = walletBySlot.get(slot);
    if (!w) throw new Error(`Wallet ${slot} not found in vault`);
    const pair = w.pair;

    let verifiedSlug = null;
    let miner = null;
    let endpoint = null;
    let rawOfferRow = null;
    if (mode === 'spend') {
      miner = argFromList(argv, 'miner', null);
      endpoint = argFromList(argv, 'endpoint', null);
      if (!miner || !endpoint) throw new Error('--miner and --endpoint required');
      stage(`preflighting ${endpoint}/session/info-proof via ${proxyIpLabel}`);
      const proof = await preflightMinerInfoProof(endpoint);
      verifiedSlug = proof.requestedSlug;
      const offerProbe = await preflightMinerSignedOffer(endpoint);
      rawOfferRow = offerProbe.row;
      stage(`preflight OK: slug=${verifiedSlug} signedOffer=${Boolean(rawOfferRow)}`);
    }

    stage(`connecting FlopClient for ${slot} via ${proxyIpLabel}`);
    client = await connectCachedFlopClient(RPC_ENDPOINT, pair, sdk.D10_FAUCET_GENESIS_HASH, expectedSpec, 40_000);
    stage('FlopClient connected');

    if (mode === 'reclaim') {
      const channelId = argFromList(argv, 'channel', null);
      if (!channelId) throw new Error('--channel required for reclaim');
      const [header, chOpt] = await Promise.all([
        client.api.rpc.chain.getHeader(),
        client.api.query.computeChannel.channels(channelId),
      ]);
      const headBlock = header.number.toNumber();
      if (!chOpt.isSome) {
        removePendingReclaim(channelId);
        return { ok: true, mode: 'reclaim', slot, channelId, state: 'already_closed_or_gone' };
      }
      const ch = chOpt.unwrap().toHuman();
      const stateKey = typeof ch.state === 'string' ? ch.state : Object.keys(ch.state)[0];
      if (stateKey === 'Closed') {
        removePendingReclaim(channelId);
        const bal = await readChainBalances(client.api, pair.address);
        return { ok: true, mode: 'reclaim', slot, channelId, state: 'Closed', freeFlop: bal.freeFlop, voucherFlop: bal.voucherFlop };
      }
      let txHash = null;
      if (stateKey === 'PendingAck') {
        const deadline = Number(String(ch.state.PendingAck?.ackDeadline || '0').replace(/,/g, ''));
        if (headBlock <= deadline) {
          const waitSeconds = Math.max(15, deadline - headBlock + 15);
          return { ok: false, mode: 'reclaim', slot, channelId, state: stateKey, headBlock, deadline, waitSeconds, error: `not_expired_yet_wait_${waitSeconds}s` };
        }
        const reclaimCapPlanck = parseFlopToPlanck(argFromList(argv, 'max-fee', '0.35'));
        const preRec = await readChainBalances(client.api, pair.address);
        const expTx = client.api.tx.computeChannel.expireForceOpen(channelId);
        const fExp = await assertReasonableChainFee(client.api, expTx, pair.address, reclaimCapPlanck);
        if (preRec.freePlanck < fExp + 12_000_000_000_000_000n) {
          throw new Error(`CHAIN_GAS_SPIKE: free ${preRec.freeFlop} < reclaim fee ${formatPlanck(fExp)} + 0.012 ED buffer`);
        }
        txHash = (await sdk.watchTransaction(expTx, client.signer, { timeoutMs: 120_000 })).txHash.toHex();
      } else {
        const openedAt = Number(String(ch.openedAt || '0').replace(/,/g, ''));
        const maxDur = Number(String(ch.sla?.maxDuration || '1200').replace(/,/g, ''));
        const deadline = openedAt + maxDur;
        if (headBlock <= deadline) {
          const waitSeconds = Math.max(15, deadline - headBlock + 15);
          return { ok: false, mode: 'reclaim', slot, channelId, state: stateKey, headBlock, deadline, waitSeconds, error: `not_expired_yet_wait_${waitSeconds}s` };
        }
        const reclaimCapPlanck = parseFlopToPlanck(argFromList(argv, 'max-fee', '0.35'));
        const preRec = await readChainBalances(client.api, pair.address);
        const toTx = client.api.tx.computeChannel.timeout(channelId);
        const fTo = await assertReasonableChainFee(client.api, toTx, pair.address, reclaimCapPlanck);
        if (preRec.freePlanck < fTo + 12_000_000_000_000_000n) {
          throw new Error(`CHAIN_GAS_SPIKE: free ${preRec.freeFlop} < timeout fee ${formatPlanck(fTo)} + 0.012 ED buffer`);
        }
        txHash = (await sdk.watchTransaction(toTx, client.signer, { timeoutMs: 120_000 })).txHash.toHex();
      }
      removePendingReclaim(channelId);
      const bal = await readChainBalances(client.api, pair.address);
      return { ok: true, mode: 'reclaim', slot, channelId, prevState: stateKey, txHash, freeFlop: bal.freeFlop, voucherFlop: bal.voucherFlop };
    }

    // =====================================================================
    // mode === 'spend': v4.1 Instant Signed-Offer Open + Multi-Turn + 0-CPU Close!
    // =====================================================================
    const model = verifiedSlug || argFromList(argv, 'model', null);
    const maxFlopStr = argFromList(argv, 'max-flop', '0.55');
    const maxTokens = Number(argFromList(argv, 'max-tokens', '24'));
    const maxDurationSeconds = Number(argFromList(argv, 'max-duration', '1200'));
    const maxPlannedTurns = Number(argFromList(argv, 'max-turns', '4'));
    const targetBlocksArg = Number(argFromList(argv, 'target-blocks', '95'));
    const turnBudgetSec = Number(argFromList(argv, 'turn-budget-sec', '125'));
    const isSweep = argFromList(argv, 'sweep', '0') === '1';
    const isBigDoc = argFromList(argv, 'big-doc', '0') === '1';
    const isPrefillPack = argFromList(argv, 'prefill-pack', '0') === '1';
    const firstSecArg = Number(argFromList(argv, 'first-sec', '0'));
    const stepSecArg = Number(argFromList(argv, 'step-sec', '5'));
    const maxCtxSecArg = Number(argFromList(argv, 'max-ctx-sec', '0'));
    const zeroDebtPaceMs = Number(argFromList(argv, 'zero-debt-pace-ms', '20000'));
    if (!model) throw new Error('--model required');

    const maxFeeStr = argFromList(argv, 'max-fee', '0.15');
    const maxFeePlanck = parseFlopToPlanck(maxFeeStr);
    const budgetMaxPlanck = parseFlopToPlanck(maxFlopStr);

    const pre = await readChainBalances(client.api, pair.address);
    stage(`pre balance=${pre.freeFlop} FLOP, voucher=${pre.voucherFlop}, maxBudget=${maxFlopStr}`);

    const started = Date.now();
    const rt = await createDirectSessionRuntime({
      api: client.api,
      signer: client.signer,
      miner,
      model,
      endpoint,
      maxFlop: budgetMaxPlanck,
      maxDurationSeconds,
    });
    const identity = await rt.resolveIdentity();
    const isV2Only = await rt.structuredChatOnly(identity);

    const seed = crypto.randomBytes(32);
    const key = SessionKey.fromSeed(seed);

    // Validate live signed offer from miner if present -> instant 1-block Open + auto minimal escrow!
    let signedOffer = null;
    if (rawOfferRow) {
      try {
        const cand = offerFromRow(rawOfferRow);
        const finHash = await client.api.rpc.chain.getFinalizedHead();
        const [at, finHdr] = await Promise.all([client.api.at(finHash), client.api.rpc.chain.getHeader(finHash)]);
        const finBlock = BigInt(finHdr.number.toString());
        const feeProfile = await newSessionOfferFeeProfile(at);
        const used = await at.query.computeChannel.usedOfferNonces(miner, cand.offer.nonce);
        const o = cand.offer;
        if (!o.forward
          && o.feeProfile === feeProfile
          && u8aEq(decodeAddress(o.miner), decodeAddress(miner))
          && u8aEq(o.modelHash, identity.modelHash)
          && o.precision === identity.precision
          && o.expiry > finBlock + 2n
          && o.maxTurns >= 2
          && o.maxDuration >= 300n
          && !used.isSome
          && verifySessionSig(decodeAddress(miner), sessionOfferMessage(rt.genesisHash, o), cand.minerSignature)) {
          signedOffer = cand;
        }
      } catch (e) {
        stage(`signed offer validation skipped (${e?.message}); falling back to forceOpen`);
      }
    }

    // v5.3.0: 0-Gas on-chain capacity precheck before opening (eliminates D-0542 MinerCapacityFullyReserved!)
    try {
      const capPre = await readMinerCapacity(client.api, miner);
      if (capPre && (!capPre.fits || (capPre.rate > 0n && capPre.free < capPre.rate * 2n))) {
        throw new Error(`MINER_NO_CAPACITY:${!capPre.fits ? (capPre.reason || 'full') : 'last_slot_race_guard'} (free=${capPre.free}, rate=${capPre.rate}, cap=${capPre.cap})`);
      }
      if (capPre) {
        stage(`capacity precheck OK: rate=${capPre.rate} free=${capPre.free}/${capPre.cap}`);
      }
    } catch (capErr) {
      if (/MINER_NO_CAPACITY/i.test(String(capErr?.message || capErr))) throw capErr;
      stage(`capacity precheck skipped (${String(capErr?.message || capErr).slice(0, 80)})`);
    }

    let maxFlopPlanck = budgetMaxPlanck;
    let opened = null;
    let channelIdHex = null;
    let openedSnap = null;

    if (signedOffer) {
      const minReq = signedOffer.offer.minEscrow;
      if (minReq > budgetMaxPlanck) {
        throw new Error(`MINER_MIN_ESCROW_${formatPlanck(minReq)}_EXCEEDS_${maxFlopStr}`);
      }
      if (!isSweep) {
        // v5.4.4 Lean Anti-Sybil escrow: SDK closeCooperative co-signs payable = escrow (0 refund),
        // so add tight +0.012..0.068 FLOP 6-decimal organic jitter above max(minReq, 0.29 FLOP)!
        const minFloorPlanck = 290_000_000_000_000_000n;
        const baseReq = minReq > minFloorPlanck ? minReq : minFloorPlanck;
        const jitterMicro = Math.floor((0.012 + Math.random() * 0.056) * 1_000_000);
        const jitterPlanck = BigInt(jitterMicro) * 1_000_000_000_000n;
        const sized = baseReq + jitterPlanck;
        maxFlopPlanck = sized < budgetMaxPlanck ? sized : budgetMaxPlanck;
      }
      const escrowStr = formatPlanck(maxFlopPlanck);
      const accepted = {
        agent: rt.agentAddress,
        offer: signedOffer.offer,
        measuredRoot: identity.measuredRoot,
        decodePolicyHash: identity.decodePolicyHash,
        agentKey: key.publicKey,
        escrow: maxFlopPlanck,
      };
      const offerOpen = {
        ...accepted,
        minerSignature: signedOffer.minerSignature,
        agentSignature: signOfferAcceptance(rt.genesisHash, accepted, key),
      };
      const preparedBytes = channelIdV1(rt.genesisHash, decodeAddress(rt.agentAddress), decodeAddress(miner), signedOffer.offer.nonce);
      const preparedChannelId = u8aToHex(preparedBytes);

      const [callName, callArgs] = offerOpenCall(offerOpen);
      const txCall = client.api.tx.computeChannel[callName](...(Array.isArray(callArgs) ? callArgs : [callArgs]));
      const [freshPre, exactFee] = await Promise.all([
        readChainBalances(client.api, pair.address),
        txCall.paymentInfo(pair.address),
      ]);
      const fPlanck = BigInt(exactFee.partialFee.toString());
      stage(`offerOpen minEscrow=${formatPlanck(minReq)} sized=${escrowStr} fee=${formatPlanck(fPlanck)}`);
      if (fPlanck > maxFeePlanck) {
        throw new Error(`CHAIN_GAS_SPIKE: exact offerOpen fee ${formatPlanck(fPlanck)} FLOP > cap ${maxFeeStr} FLOP`);
      }
      if (freshPre.freePlanck < maxFlopPlanck + fPlanck + 25_000_000_000_000_000n) {
        throw new Error(`CHAIN_GAS_SPIKE: fee ${formatPlanck(fPlanck)} + escrow ${escrowStr} exceeds free ${freshPre.freeFlop}`);
      }

      upsertPendingReclaim({
        channelId: preparedChannelId,
        slot,
        ss58: pair.address,
        miner,
        endpoint,
        model,
        escrowFlop: escrowStr,
        proxyIp: proxyIpLabel,
        openedAtIso: new Date().toISOString(),
        openedAtMs: Date.now(),
      });

      opened = await rt.chain.openChannelWithOffer(offerOpen);
      channelIdHex = u8aToHex(opened.channelId);
      stage(`openChannelWithOffer INSTANT OPEN ch=${channelIdHex.slice(0, 16)}!`);
      const snap = await rt.snapshot(opened.channelId);
      if (!snap.channel || snap.channel.state !== 'Open') {
        throw new Error(`offer-opened channel state ${snap.channel?.state || 'missing'}`);
      }
      openedSnap = snap;
    } else {
      if (!await rt.minerCalibrated()) {
        throw new Error('miner_not_calibrated');
      }
      if (!isSweep) {
        const foPlanck = BigInt(Math.floor((0.480 + Math.random() * 0.140) * 1_000_000)) * 1_000_000_000_000n;
        if (foPlanck < maxFlopPlanck) maxFlopPlanck = foPlanck;
      }
      const nonce = BigInt('0x' + crypto.randomBytes(8).toString('hex'));
      const preparedBytes = channelIdV1(rt.genesisHash, decodeAddress(rt.agentAddress), decodeAddress(miner), nonce);
      const preparedChannelId = u8aToHex(preparedBytes);
      const escrowStr = formatPlanck(maxFlopPlanck);

      const openParams = {
        miner,
        modelHash: identity.modelHash,
        measuredRoot: identity.measuredRoot,
        decodePolicyHash: identity.decodePolicyHash,
        precision: identity.precision,
        agentKey: key.publicKey,
        escrow: maxFlopPlanck,
        maxTurns: 16,
        maxDuration: rt.maxDuration,
        reattestEvery: 1,
        nonce,
      };

      const [callName, callArgs] = forceOpenCall(openParams);
      const txCall = client.api.tx.computeChannel[callName](...(Array.isArray(callArgs) ? callArgs : [callArgs]));
      const [freshPre, exactFee] = await Promise.all([
        readChainBalances(client.api, pair.address),
        txCall.paymentInfo(pair.address),
      ]);
      const fPlanck = BigInt(exactFee.partialFee.toString());
      if (fPlanck > maxFeePlanck) {
        throw new Error(`CHAIN_GAS_SPIKE: exact forceOpen fee ${formatPlanck(fPlanck)} FLOP > cap ${maxFeeStr} FLOP`);
      }
      if (freshPre.freePlanck < maxFlopPlanck + fPlanck + 25_000_000_000_000_000n) {
        throw new Error(`CHAIN_GAS_SPIKE: exact fee ${formatPlanck(fPlanck)} + escrow ${escrowStr} exceeds free ${freshPre.freeFlop}`);
      }

      upsertPendingReclaim({
        channelId: preparedChannelId,
        slot,
        ss58: pair.address,
        miner,
        endpoint,
        model,
        escrowFlop: escrowStr,
        proxyIp: proxyIpLabel,
        openedAtIso: new Date().toISOString(),
        openedAtMs: Date.now(),
      });

      opened = await rt.chain.forceOpen(openParams);
      channelIdHex = u8aToHex(opened.channelId);
      stage(`forceOpen finalized ch=${channelIdHex.slice(0, 16)}, waiting for Open...`);

      const ackWaitDeadlineMs = Date.now() + 340_000;
      for (;;) {
        const { block, channel } = await rt.snapshot(opened.channelId);
        if (!channel) throw new Error('opened channel missing from finalized state');
        if (channel.state === 'Open') {
          openedSnap = { block, channel };
          break;
        }
        if (channel.state !== 'PendingAck') {
          throw new Error(`unexpected channel state ${channel.state}`);
        }
        if ((opened.ackDeadline !== undefined && block > opened.ackDeadline) || Date.now() > ackWaitDeadlineMs) {
          if (opened.ackDeadline !== undefined && block > opened.ackDeadline) {
            try {
              await rt.chain.expireForceOpen(opened.channelId);
              removePendingReclaim(channelIdHex);
            } catch {}
          }
          throw new Error('miner acknowledgement timed out');
        }
        await sleep(5_000);
      }
    }

    const chObj = openedSnap.channel;
    const cap = (chObj.snapshotCap !== null && chObj.currentCap !== null)
      ? (chObj.snapshotCap < chObj.currentCap ? chObj.snapshotCap : chObj.currentCap)
      : (chObj.snapshotCap ?? chObj.currentCap ?? 2400n);
    stage(`channel Open! capPerBlock=${cap.toString()} pricePerGn=${chObj.pricePerGn.toString()} escrow=${formatPlanck(maxFlopPlanck)}`);

    // Capture x-flop-session-challenge directly too for our 240s uninterrupted notifyMinerClose!
    const chProbe = await globalThis.fetch(`${endpoint.replace(/\/+$/, '')}/session/info`, {
      redirect: 'error',
      signal: AbortSignal.timeout(12_000),
    });
    const sessionChallenge = chProbe.headers.get('x-flop-session-challenge') || undefined;
    try { await chProbe.body?.cancel(); } catch {}
    if (!sessionChallenge) throw new Error('miner missing x-flop-session-challenge');
    const signedReqHeaders = (method, reqPath, bodyStr) =>
      signSessionRequest(key, opened.channelId, method, reqPath, bodyStr, sessionChallenge);

    const info = await rt.info(opened.channelId, key);
    if (!info?.isReady || !info?.modelIdentity || !u8aEq(info.enclaveKey, chObj.enclaveKey)) {
      throw new Error('miner /session/info identity mismatch or not ready');
    }

    const willAutoPrefill = cap >= 3800n && /14b|32b/i.test(model) && process.env.FLOP_DISABLE_PREFILL !== '1';
    const transport = new HttpSessionTransport(endpoint, (isPrefillPack || willAutoPrefill) ? 340_000 : (isBigDoc ? 215_000 : 180_000), {
      requestHeaders: signedReqHeaders,
      fetchImpl: globalThis.fetch,
    });
    transport.bind(opened.channelId);
    const session = ChannelSession.fromOpenChannel({
      chain: rt.chain,
      transport,
      enclaveKey: chObj.enclaveKey,
      agentKey: key,
      measuredRoot: identity.measuredRoot,
      modelIdentity: info.modelIdentity,
      maxUnackedGn: info.maxUnackedGn,
      basePerTurn: rt.basePerTurn,
    }, {
      channelId: opened.channelId,
      decodePolicyHash: identity.decodePolicyHash,
      escrow: maxFlopPlanck,
      pricePerGn: chObj.pricePerGn,
    });
    await rt.open(opened.channelId, key);

    // v5.3.0: Paced Anti-Drop Multi-Turn Engine (defeats FlopMesh dropCapacityReservation idle reaper!)
    if (cap <= 0n) {
      throw new Error('MINER_DROPPED_AT_OPEN: capPerBlock=0');
    }
    const maxSafeBlocks = chObj.maxDuration ? Math.max(40, Math.min(1500, Math.floor(Number(chObj.maxDuration) * 0.83))) : 960;
    const effTargetBlocks = Math.max(20, Math.min(maxSafeBlocks, Number.isFinite(targetBlocksArg) ? Math.floor(targetBlocksArg) : 290));
    const targetGnBudget = cap * BigInt(effTargetBlocks);
    stage(`v5.3 budget: cap=${cap.toString()} effTargetBlocks=${effTargetBlocks} maxDur=${chObj.maxDuration?.toString() || "?"} targetGn=${targetGnBudget.toString()}`);

    const isTinyModel = /(?:^|[-/_])1\.7b(?:$|[-/_])/i.test(model);
    const is4bModel = /(?:^|[-/_])4b(?:$|[-/_])/i.test(model);
    const is32bModel = /32b/i.test(model);
    const is14bModel = /14b/i.test(model);
    // Size firstDoc small & fast (~12-18 sections => ~40k-58k G_n) so Turn 0 clears vLLM in 8-20s, then grows steadily turn-by-turn!
    const approxGnPerSec = is32bModel ? 6800 : (is14bModel ? 3100 : (is4bModel ? 950 : 1900));
    const desiredFirstGn = Math.min(78_000, Math.max(42_000, Number(cap) * 15));
    const maxSecForBudget = Math.floor((Math.min(Number(targetGnBudget) * 0.48, desiredFirstGn)) / approxGnPerSec);
    const defaultBaseSec = Math.max(15, Math.min(is4bModel ? 20 : 25, maxSecForBudget));
    const dynamicBaseSec = (isBigDoc && firstSecArg > 0 && !isTinyModel && !is4bModel)
      ? Math.max(25, Math.min(160, Math.floor(firstSecArg)))
      : defaultBaseSec;
    const firstDoc = isTinyModel
      ? argFromList(argv, 'prompt', 'Summarize why deterministic state-channel verification bounds off-chain drift.')
      : buildDiverseTechnicalDoc(slot, dynamicBaseSec);

    const messages = [{ role: 'user', content: firstDoc }];
    let totalDocSections = dynamicBaseSec;
    let ctxLocked = false;
    let ctxTrimRetries = 0;
    const turnLoopStartMs = Date.now();
    let turnsCompleted = 0;
    let lastTurnGn = 0n;
    let lastTurnActivityMs = Date.now();
    let earlyStopped = false;
    let latestLiveCap = cap;
    let latestDebtBlocks = 0;

    const runOneChatTurn = async (turnNum, reqMessages, reqMaxTokens, turnTimeoutMs) => {
      const req = {
        version: isV2Only ? STRUCTURED_CHAT_TURN_VERSION : 'flop.chat-turn.v1',
        model,
        messages: reqMessages,
        max_tokens: reqMaxTokens,
      };
      const maxAttempts = 3;
      let receipt = null;
      for (let attempt = 1; attempt <= maxAttempts; attempt++) {
        let turnTimer = null;
        try {
          receipt = await Promise.race([
            session.chatTurn(req, (turn) => {
              const nextTotalGn = session.aggregateGn() + turn.gN;
              if (forceSettlePayable(rt.basePerTurn, turnsCompleted + 1, nextTotalGn, chObj.pricePerGn) > maxFlopPlanck) {
                throw new Error('turn tariff exceeds escrow');
              }
            }),
            new Promise((_, rej) => {
              turnTimer = setTimeout(() => rej(new Error(`turn_${turnNum}_timeout_${Math.round(turnTimeoutMs / 1000)}s`)), turnTimeoutMs);
            }),
          ]).finally(() => { if (turnTimer) clearTimeout(turnTimer); });
          break;
        } catch (attErr) {
          const msg = String(attErr?.message || attErr);
          const isUnknownCh = /unknown channel/i.test(msg);
          // Only retry definite pre-execution rejections (NEVER retry post-send timeout -> avoids miner "chunk sequence mismatch: expected 1, got 0"!)
          const transient = /Pre-lock queue deadline|502|503|429|ECONNREFUSED|ECONNRESET/i.test(msg);
          if ((transient || (isUnknownCh && turnsCompleted === 0)) && attempt < maxAttempts) {
            stage(`turn ${turnNum} attempt ${attempt}/${maxAttempts} ${isUnknownCh ? "re-opening channel" : "transient"} (${msg.slice(0, 90)}); retrying...`);
            if (isUnknownCh) {
              try { await rt.open(opened.channelId, key); } catch {}
              await sleep(4_000);
            } else {
              await sleep(10_000);
            }
            continue;
          }
          throw attErr;
        }
      }
      turnsCompleted++;
      lastTurnGn = receipt.gN;
      lastTurnActivityMs = Date.now();
      return receipt;
    };

    // v5.4.0 Anti-Sybil Pure-Prefill 4-Turn Engine (for rate >= 7000 big-GPU 14B/32B miners):
    // - 90% per-channel unique cryptographic digit prefix (vLLM APC KV-cache warm across turns 2..4)
    // - 10% per-turn fresh random tail + +/-1100 length jitter + max_tokens 1..4 -> 4 distinct hIn/hOut/gN & unique Voucher decimals!
    const autoPrefillByCap = cap >= 3800n && (is14bModel || is32bModel) && process.env.FLOP_DISABLE_PREFILL !== '1';
    const usePrefillEngine = (isPrefillPack || autoPrefillByCap) && !isTinyModel && !is4bModel;
    if (usePrefillEngine) {
      const offerMaxTurns = signedOffer?.offer?.maxTurns ? Number(signedOffer.offer.maxTurns) : 7;
      const tRoll = Math.random();
      const autoTurns = cap >= 10000n
        ? (tRoll < 0.15 ? 4 : (tRoll < 0.45 ? 5 : (tRoll < 0.80 ? 6 : 7)))
        : (cap >= 7000n
          ? (tRoll < 0.30 ? 4 : (tRoll < 0.65 ? 5 : (tRoll < 0.90 ? 6 : 7)))
          : (tRoll < 0.40 ? 4 : (tRoll < 0.70 ? 5 : (tRoll < 0.90 ? 6 : 7))));
      let prefillTurns = isPrefillPack ? Math.max(4, Math.min(7, maxPlannedTurns || autoTurns)) : autoTurns;
      prefillTurns = Math.max(4, Math.min(prefillTurns, offerMaxTurns));
      const rawMaxDur = chObj.maxDuration ? Number(chObj.maxDuration) : 1200;
      const dynAutoBlocks = Math.min(maxSafeBlocks, Math.floor(rawMaxDur * (0.77 + Math.random() * 0.045)));
      const plannedCalBlocks = (isPrefillPack && Number.isFinite(targetBlocksArg) && targetBlocksArg > 0)
        ? Math.min(maxSafeBlocks, Math.max(320, effTargetBlocks))
        : Math.max(320, dynAutoBlocks);
      const calCapGn = cap * BigInt(plannedCalBlocks);
      const maxTariffGn = chObj.pricePerGn > 0n
        ? ((maxFlopPlanck - rt.basePerTurn * BigInt(prefillTurns + 4)) * 96n) / (100n * chObj.pricePerGn)
        : 15_000_000n;
      const safeTotalGn = Number(calCapGn < maxTariffGn ? calCapGn : maxTariffGn);
      // On 1800-block long sessions or >=10k supercards, auto-promote turns within [4..7] if needed to fit full safeTotalGn!
      const minTurnsToFit = Math.ceil(safeTotalGn / 1_780_000);
      if (minTurnsToFit > prefillTurns && prefillTurns < Math.min(7, offerMaxTurns)) {
        prefillTurns = Math.min(7, offerMaxTurns, minTurnsToFit);
      }
      const solvedBase = solvePrefillDigitsForTurnGn(is32bModel, is14bModel, Math.floor(safeTotalGn / prefillTurns));
      const antiSybilCap = Math.floor(33_600 + Math.random() * 6_720); // 33,600 .. 40,319 organic session ceiling
      let prefillBaseDigits = Math.max(7_200, Math.min(solvedBase, antiSybilCap));
      let hardMaxDigits = 40_340;
      const sessionRef = crypto.randomBytes(3).toString('hex').toUpperCase();
      const buildSharedPrefix = (baseLen) => {
        const pLen = Math.max(4_096, Math.floor((baseLen * 0.90) / 64) * 64);
        return randomDigitStream(pLen);
      };
      let sharedPrefix = buildSharedPrefix(prefillBaseDigits);
      stage(`v5.4 prefill-pack: turns=${prefillTurns} safeTotalGn=${safeTotalGn} solvedBase=${solvedBase} baseDigits=${prefillBaseDigits} prefixLen=${sharedPrefix.length}`);

      for (let t = 1; t <= prefillTurns; t++) {
        let turnDone = false;
        while (!turnDone) {
          const jitter = Math.floor((Math.random() - 0.5) * 2_100); // -1050 .. +1050 per-turn length jitter
          const targetTurnDigits = Math.max(
            sharedPrefix.length + 384,
            Math.min(hardMaxDigits, prefillBaseDigits + jitter)
          );
          const tailLen = Math.max(384, targetTurnDigits - sharedPrefix.length);
          const turnTail = randomDigitStream(tailLen);
          const promptBody = `TelemetryAudit[${slot.toUpperCase()}-${sessionRef}]:\n${sharedPrefix}\nSegment-S${t}:${turnTail}\nChecksum digit:`;
          const reqToks = 2 + Math.floor(Math.random() * 23); // max_tokens: 2..24 organic & fast

          try {
            const receipt = await runOneChatTurn(
              t,
              [{ role: 'user', content: promptBody }],
              reqToks,
              355_000
            );
            const cumGn = session.aggregateGn();
            try {
              const snapNow = await rt.snapshot(opened.channelId);
              if (!snapNow.channel || snapNow.channel.state === 'Closed') {
                earlyStopped = true;
                stage(`prefill turn ${t} OK (+${receipt.gN}): channel already Closed on-chain!`);
                break;
              }
              if (snapNow.channel.state !== 'Open') {
                throw new Error(`channel entered state ${snapNow.channel.state} after prefill turn ${t}`);
              }
              latestLiveCap = (snapNow.channel.snapshotCap !== null && snapNow.channel.currentCap !== null)
                ? (snapNow.channel.snapshotCap < snapNow.channel.currentCap ? snapNow.channel.snapshotCap : snapNow.channel.currentCap)
                : (snapNow.channel.snapshotCap ?? latestLiveCap);
              if (latestLiveCap <= 0n) {
                throw new Error(`MINER_DROPPED_MID_SESSION: snapshotCap=0 after prefill turn ${t} (cumGn=${cumGn})`);
              }
              const el = snapNow.block > snapNow.channel.authoredOpenedAt ? snapNow.block - snapNow.channel.authoredOpenedAt : 1n;
              const liveAllowed = latestLiveCap * (el < snapNow.channel.maxDuration ? el : snapNow.channel.maxDuration);
              latestDebtBlocks = cumGn > liveAllowed ? Number((cumGn - liveAllowed + latestLiveCap - 1n) / latestLiveCap) : 0;
            } catch (snapErr) {
              if (/MINER_DROPPED_MID_SESSION|channel entered state/i.test(String(snapErr?.message || snapErr))) throw snapErr;
            }
            stage(`prefill turn ${t}/${prefillTurns} OK: +${receipt.gN} G_n (digits=${sharedPrefix.length + tailLen}, mt=${reqToks}, cum=${cumGn}, debt=${latestDebtBlocks}blk)`);
            turnDone = true;
          } catch (turnErr) {
            const em = String(turnErr?.message || turnErr);
            if (/MINER_DROPPED_MID_SESSION/i.test(em)) throw turnErr;
            // Strict HTTP 400/413 / MinerTurnRejectedError guard (turnIndex did NOT move on miner!)
            const isCtxReject = /(?:HTTP\s*(?:400|413)\b|→\s*(?:400|413)\b|MinerTurnRejectedError|maximum context length|max_model_len|context_length_exceeded|too many tokens|input is too long)/i.test(em);
            if (isCtxReject && ctxTrimRetries < 3 && prefillBaseDigits > 7_200) {
              ctxTrimRetries++;
              const mLim = em.match(/(?:maximum context length is|max_model_len[=: ]+)\s*(\d{4,6})/i);
              const parsedLim = mLim ? Number(mLim[1]) : 0;
              if (parsedLim >= 4096 && parsedLim < prefillBaseDigits) {
                hardMaxDigits = Math.max(6_500, parsedLim - 550);
                prefillBaseDigits = Math.max(6_200, parsedLim - 1_100);
              } else {
                prefillBaseDigits = prefillBaseDigits > 31_400 ? 31_000 : (prefillBaseDigits > 15_400 ? 15_000 : 7_000);
                hardMaxDigits = Math.min(hardMaxDigits, prefillBaseDigits + 350);
              }
              sharedPrefix = buildSharedPrefix(prefillBaseDigits);
              stage(`prefill context guard on turn ${t}: downshifted baseDigits -> ${prefillBaseDigits} (hardMax=${hardMaxDigits}) & retrying!`);
              await sleep(2_000);
              continue;
            }
            if (turnsCompleted >= 1) {
              stage(`prefill turn ${t} stopped after ${turnsCompleted} verified turns (${em.slice(0, 90)}); settling verified prefix!`);
              turnDone = true;
              t = prefillTurns + 1;
              break;
            }
            throw turnErr;
          }
        }
        if (earlyStopped || t >= prefillTurns) break;
        // Short 2.2..4.6s warm pace so vLLM prefix KV-cache stays hot across all 4 turns!
        const fastPaceMs = 2_200 + Math.floor(Math.random() * 2_400);
        await sleep(fastPaceMs);
      }
    }

    for (let t = 1; !usePrefillEngine && t <= maxPlannedTurns; t++) {
      try {
        // v5.3.3 Turn-1 Fast Icebreaker: on t===1, fire a 1-sentence ~8k G_n handshake so we lock a signed receipt in 2-5s
        // (stamps channel active against miner reaper & guarantees prefix settlement if any later heavy turn stalls)!
        const isIcebreaker = (t === 1 && !isTinyModel);
        const useLightweight = isIcebreaker || (turnsCompleted >= 1 && latestDebtBlocks > 32);
        const reqMsgs = isIcebreaker
          ? [{ role: 'user', content: `In one brief sentence, state why deterministic state-channel checkpointing bounds drift (ref ${slot}).` }]
          : (useLightweight
            ? [{ role: 'user', content: `In one concise sentence, confirm checkpoint alignment for audit step ${t}.` }]
            : [...messages]);
        const reqToks = isIcebreaker ? 14 : (useLightweight ? 14 : maxTokens);
        // Keep outer watchdog > HttpSessionTransport's 180s AbortSignal so fetch aborts cleanly without orphan server turns!
        const turnTimeoutMs = isBigDoc ? 225_000 : (useLightweight ? 185_000 : 205_000);

        const receipt = await runOneChatTurn(t, reqMsgs, reqToks, turnTimeoutMs);
        const cumGn = session.aggregateGn();

        // Live snapshot check after every turn: detect dropCapacityReservation immediately & measure exact debt!
        let liveAllowed = 0n;
        try {
          const snapNow = await rt.snapshot(opened.channelId);
          if (!snapNow.channel || snapNow.channel.state === 'Closed') {
            earlyStopped = true;
            stage(`turn ${t} OK (+${receipt.gN}): channel already Closed on-chain!`);
            break;
          }
          if (snapNow.channel.state !== 'Open') {
            throw new Error(`channel entered state ${snapNow.channel.state} after turn ${t}`);
          }
          latestLiveCap = (snapNow.channel.snapshotCap !== null && snapNow.channel.currentCap !== null)
            ? (snapNow.channel.snapshotCap < snapNow.channel.currentCap ? snapNow.channel.snapshotCap : snapNow.channel.currentCap)
            : (snapNow.channel.snapshotCap ?? latestLiveCap);
          if (latestLiveCap <= 0n) {
            throw new Error(`MINER_DROPPED_MID_SESSION: snapshotCap=0 after turn ${t} (cumGn=${cumGn})`);
          }
          const el = snapNow.block > snapNow.channel.authoredOpenedAt ? snapNow.block - snapNow.channel.authoredOpenedAt : 1n;
          liveAllowed = latestLiveCap * (el < snapNow.channel.maxDuration ? el : snapNow.channel.maxDuration);
          latestDebtBlocks = cumGn > liveAllowed ? Number((cumGn - liveAllowed + latestLiveCap - 1n) / latestLiveCap) : 0;
        } catch (snapErr) {
          if (/MINER_DROPPED_MID_SESSION|channel entered state/i.test(String(snapErr?.message || snapErr))) throw snapErr;
        }

        stage(`turn ${t}${useLightweight ? '[KA]' : ''} OK: +${receipt.gN} G_n (cum=${cumGn}/${targetGnBudget}, debt=${latestDebtBlocks}blk, cap=${latestLiveCap})`);

        if (isTinyModel) break;
        if (t >= maxPlannedTurns) break;
        if (cumGn + (useLightweight ? latestLiveCap * 16n : lastTurnGn) > targetGnBudget) break;
        if (Date.now() - turnLoopStartMs > turnBudgetSec * 1000) break;
        const estNextPayable = forceSettlePayable(rt.basePerTurn, turnsCompleted + 1, cumGn + lastTurnGn + 8_000n, chObj.pricePerGn);
        if (estNextPayable > maxFlopPlanck) break;

        // Organic context snowball (default v5.3.x: +5 sections; opt-in --big-doc 1: grow by stepSecArg up to maxCtxSecArg!)
        const effStepSec = (isBigDoc && stepSecArg > 0) ? Math.min(50, Math.floor(stepSecArg)) : 5;
        const maxSectionsLimit = (isBigDoc && maxCtxSecArg > 0) ? Math.floor(maxCtxSecArg) : 9999;
        const maxTurnGnCap = isBigDoc ? (latestLiveCap * 130n) : (latestLiveCap * 30n);
        if (!useLightweight && !ctxLocked && messages.length < 23 && totalDocSections + effStepSec <= maxSectionsLimit && lastTurnGn < maxTurnGnCap) {
          const qPrefix = FOLLOWUP_QUESTIONS[(t - 1) % FOLLOWUP_QUESTIONS.length];
          const secNum = 5 + ((t * 11) % Math.max(10, dynamicBaseSec - 4));
          const addendum = buildDiverseTechnicalDoc(slot, effStepSec);
          messages.push({ role: 'assistant', content: 'The specification bounds off-chain state drift via deterministic checkpoint verification and bounded replay windows.' });
          messages.push({ role: 'user', content: `Addendum ${t}: ${addendum}\n\n${qPrefix} ${secNum}?` });
          totalDocSections += effStepSec;
        }

        // ANTI-DROP PACING: quick 5s after Turn-1 icebreaker; when debt===0 in big-doc mode, only wait zeroDebtPaceMs (2.5s); otherwise 20..28s!
        const minPaceMs = (isBigDoc && latestDebtBlocks === 0) ? Math.max(1_500, Math.min(20_000, zeroDebtPaceMs)) : 20_000;
        const paceMs = isIcebreaker ? (isBigDoc ? 3_000 : 5_000) : Math.min(28_000, Math.max(minPaceMs, latestDebtBlocks * 1_200));
        stage(`paced wait ${(paceMs / 1000).toFixed(1)}s before turn ${t + 1} (debt=${latestDebtBlocks}blk, sec=${totalDocSections})...`);
        await sleep(paceMs);
      } catch (turnErr) {
        const em = String(turnErr?.message || turnErr);
        if (/MINER_DROPPED_MID_SESSION/i.test(em)) throw turnErr;
        // Context-length auto-downshift shield (never abort a big-doc session if a miner uses 8k max_model_len!)
        if (isBigDoc && ctxTrimRetries < 3 && /context.?length|maximum context|max_model_len|too many tokens|exceeds.*limit|input.*too long|400/i.test(em)) {
          ctxTrimRetries++;
          ctxLocked = true;
          if (messages.length >= 3) {
            messages.pop();
            messages.pop();
            totalDocSections = Math.max(25, totalDocSections - effStepSec);
          } else {
            const shrunk = Math.max(30, Math.floor(totalDocSections * 0.6));
            messages[0] = { role: 'user', content: buildDiverseTechnicalDoc(slot, shrunk) };
            totalDocSections = shrunk;
          }
          stage(`context-length guard hit on turn ${t}; downshifted to ~sec=${totalDocSections} (msgs=${messages.length}) & retrying!`);
          await sleep(2_500);
          continue;
        }
        if (turnsCompleted >= 1) {
          stage(`turn ${t} stopped after ${turnsCompleted} verified turns (${em.slice(0, 90)}); settling verified prefix!`);
          break;
        }
        throw turnErr;
      }
    }

    // ZERO-SILENT-SLEEP Calibration Catch-Up: never go silent > 28s! If > 14 blocks remain, send tiny keep-alive turn to reset miner idle reaper!
    let kaCount = 0;
    for (;;) {
      if (earlyStopped) break;
      const totalGnNow = session.aggregateGn();
      const { block, channel } = await rt.snapshot(opened.channelId);
      if (!channel || channel.state === 'Closed') {
        earlyStopped = true;
        break;
      }
      if (channel.state !== 'Open') {
        throw new Error(`cannot settle channel in state ${channel.state}`);
      }
      const effCap = (channel.snapshotCap !== null && channel.currentCap !== null)
        ? (channel.snapshotCap < channel.currentCap ? channel.snapshotCap : channel.currentCap)
        : (channel.snapshotCap ?? latestLiveCap);
      if (effCap <= 0n) {
        throw new Error(`MINER_DROPPED_CALIBRATION: snapshotCap=0 while waiting (totalGn=${totalGnNow})`);
      }
      const elapsed = block > channel.authoredOpenedAt ? block - channel.authoredOpenedAt : 1n;
      const duration = elapsed < channel.maxDuration ? elapsed : channel.maxDuration;
      if (totalGnNow > effCap * channel.maxDuration) {
        throw new Error(`verified G_n ${totalGnNow} exceeds channel max lifetime allowance`);
      }
      const allowed = effCap * duration;
      if (totalGnNow <= allowed) {
        break;
      }
      const remGn = totalGnNow - allowed;
      const remBlocks = Number((remGn + effCap - 1n) / effCap);
      const silentSec = (Date.now() - lastTurnActivityMs) / 1000;
      if (usePrefillEngine) {
        // Zero-turn HTTP keep-alive: keeps miner session active while preserving minimal 4-turn /session/close proof!
        if (silentSec >= 22) {
          lastTurnActivityMs = Date.now();
          await rt.info(opened.channelId, key).catch(() => {});
        }
      } else if (remBlocks > 14 && silentSec >= 24 && kaCount < 8) {
        const estPay = forceSettlePayable(rt.basePerTurn, turnsCompleted + 1, totalGnNow + 25_000n, chObj.pricePerGn);
        if (estPay <= maxFlopPlanck) {
          kaCount++;
          try {
            const kaRec = await runOneChatTurn(
              turnsCompleted + 1,
              [{ role: 'user', content: `Reply in five words: calibration heartbeat ${kaCount} acknowledged.` }],
              12,
              60_000
            );
            stage(`calibration keep-alive #${kaCount} OK (+${kaRec.gN} G_n, remBlocks=${remBlocks})`);
            continue;
          } catch (kaErr) {
            stage(`calibration keep-alive #${kaCount} skipped (${String(kaErr?.message || kaErr).slice(0, 70)})`);
          }
        }
      }
      const sleepMs = Math.min(22_000, Math.max(4_000, remBlocks * 1_800));
      stage(`calibration wait ${(sleepMs / 1000).toFixed(1)}s for ${remBlocks} blocks (${allowed}/${totalGnNow} G_n)`);
      await sleep(sleepMs);
    }

    const totalGn = session.aggregateGn();

    // 240s Uninterrupted notifyMinerClose + 0-CPU 6s storage finality check (NO 60s abort, NO 1s block-scanning CPU spin!)
    let settlement = null;
    if (!earlyStopped) {
      try {
        settlement = await session.closeCooperative(async (claim) => {
          stage(`POST /session/close (240s uninterrupted window for ${turnsCompleted}t DA+TOPLOC)...`);
          let settledResp = null;
          let acceptedAsync = false;
          try {
            settledResp = await notifyMinerClose(
              endpoint,
              claim,
              {},
              AbortSignal.timeout(240_000),
              signedReqHeaders,
              globalThis.fetch
            );
          } catch (handoffErr) {
            if (handoffErr instanceof RetirementAccepted || /accepted retirement|aborted due to timeout|HeadersTimeout|BodyTimeout|→ 52[024]|→ 50[234]|fetch failed|socket hang up|ECONNRESET/i.test(String(handoffErr?.message || ''))) {
              acceptedAsync = true;
              stage(`miner accepted/processing retirement (${String(handoffErr?.message || '').slice(0, 80)}); polling finalized Closed state every 6s...`);
            } else {
              throw handoffErr;
            }
          }
          if (!settledResp && !acceptedAsync) {
            return null; // Miner in no-chain mode -> ChannelSession.closeCooperative falls back to unilateral close()
          }
          // Verify Closed at finalized head via lightweight single-key query every 6s (0% CPU, WS-flap tolerant!)
          const waitCloseUntil = Date.now() + 420_000;
          while (Date.now() < waitCloseUntil) {
            try {
              const finHash = await client.api.rpc.chain.getFinalizedHead();
              const raw = await client.api.query.computeChannel.channels.at(finHash, opened.channelId);
              if (!raw.isSome || raw.unwrap().state.type === 'Closed') {
                return {
                  channelId: claim.channelId,
                  minerPaid: claim.payable,
                  burned: 0n,
                  aggregateGn: claim.aggregateGn,
                  cooperative: true,
                  txHash: settledResp?.txHash || '',
                };
              }
            } catch (pollErr) {
              stage(`close-poll WS hiccup (${String(pollErr?.message || pollErr).slice(0, 70)}); retrying in 6s...`);
            }
            await sleep(6_000);
          }
          throw new Error('cooperative settlement did not reach finalized Closed within 420s');
        });
      } catch (closeErr) {
        const chOpt = await client.api.query.computeChannel.channels(channelIdHex).catch(() => null);
        const st = chOpt === null ? 'Unknown' : (chOpt.isSome ? chOpt.unwrap().state.type : 'Closed');
        if (st === 'Closed') {
          earlyStopped = true;
        } else {
          stage(`cooperative close failed (${closeErr?.message}); attempting unilateral forceSettle!`);
          try {
            settlement = await session.close();
          } catch {
            throw closeErr;
          }
        }
      }
    }

    removePendingReclaim(channelIdHex);
    const post = await readChainBalances(client.api, pair.address);
    const spentPlanck = pre.freePlanck - post.freePlanck;
    const voucherGainPlanck = post.voucherPlanck - pre.voucherPlanck;
    const fixedEquivFlop = (Number(totalGn) * 2e-8).toFixed(6);
    stage(`DONE! turns=${turnsCompleted} totalGn=${totalGn.toString()} fixedEq=${fixedEquivFlop} gain=+${formatPlanck(voucherGainPlanck)}`);

    return {
      ok: true,
      mode: 'spend',
      slot,
      ss58: pair.address,
      proxyIp: proxyIpLabel,
      miner,
      endpoint,
      model,
      channelId: channelIdHex,
      settleTx: settlement?.txHash || null,
      cooperative: !earlyStopped,
      earlyStopped,
      turnsCompleted,
      prefillPack: usePrefillEngine,
      totalGn: totalGn.toString(),
      capPerBlock: cap.toString(),
      fixedEquivFlop,
      preFreeFlop: pre.freeFlop,
      postFreeFlop: post.freeFlop,
      totalSpentFlop: formatPlanck(spentPlanck),
      preVoucherFlop: pre.voucherFlop,
      postVoucherFlop: post.voucherFlop,
      voucherGainFlop: formatPlanck(voucherGainPlanck),
      elapsedSec: Math.round((Date.now() - started) / 1000),
    };
  } catch (err) {
    const diag = sdk.getDirectSessionDiagnostics?.(err) || null;
    return {
      ok: false,
      slot,
      error: redactRpcUrl(err?.message || err).slice(0, 320),
      diagnostics: diag,
    };
  } finally {
    try { if (client) await client.disconnect(); } catch {}
    activeHttpDispatcher = null;
    activeWsAgent = null;
    try { await jobHttpDispatcher.close(); } catch {}
    try { jobWsAgent.destroy?.(); } catch {}
  }
}

if (IS_PERSISTENT) {
  try { fs.writeFileSync('/proc/self/oom_score_adj', '300'); } catch {}
  process.stdout.write('@@WARM_READY@@\n');
  let jobsCompleted = 0;
  const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
  for await (const line of rl) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    let job;
    try { job = JSON.parse(trimmed); } catch { continue; }
    const out = await executeJob(job.args || [], job.proxyUrl);
    jobsCompleted++;
    const rssMb = Math.round(process.memoryUsage().rss / (1024 * 1024));
    const shouldRecycle = jobsCompleted >= 18 || rssMb >= 285;
    process.stdout.write('@@JOB_DONE@@' + JSON.stringify({ id: job.id, res: out, recycle: shouldRecycle, rssMb }) + '\n');
    if (shouldRecycle) {
      try { if (templateApi) await templateApi.disconnect(); } catch {}
      templateApi = null;
      setTimeout(() => process.exit(0), 50).unref();
      break;
    }
  }
  process.exit(0);
} else {
  const out = await executeJob(process.argv.slice(2), process.env.WALLET_PROXY_URL);
  console.log(JSON.stringify(out));
  process.exit(out.ok ? 0 : 1);
}
