import fs from 'node:fs';
import path from 'node:path';
import { execSync } from 'node:child_process';
import { fetch as undiciFetch, Agent } from 'undici';
import { FLOP_NETWORK_PROFILES } from '@flop-labs/sdk';
import { ROOT, ProxyPool } from './proxy-pool.mjs';

const CLAIMS_FILE = path.join(ROOT, 'state', 'claims.json');
const DAEMON_FILE = path.join(ROOT, 'state', 'daemon-status.json');
const FLEET_FILE = path.join(ROOT, 'state', 'fleet-status.json');
const FAUCET_ENDPOINT = (process.env.FLOP_FAUCET || FLOP_NETWORK_PROFILES.testnet.faucet).replace(/\/+$/, '');

const agent = new Agent({ connect: { timeout: 10_000 } });

function fmtDuration(sec) {
  if (sec === null || !Number.isFinite(sec)) return 'unknown';
  const neg = sec < 0 ? '-' : '';
  const abs = Math.abs(Math.round(sec));
  const h = Math.floor(abs / 3600);
  const m = Math.floor((abs % 3600) / 60);
  const s = abs % 60;
  return `${neg}${h}h ${m}m ${s}s`;
}

function fmtCst(iso) {
  if (!iso) return 'N/A';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return new Date(d.getTime() + 8 * 3600_000).toISOString().replace('T', ' ').slice(0, 19) + ' CST';
}

let tmuxSniperRunning = false;
let tmuxFleetRunning = false;
try {
  const out = execSync('tmux ls 2>/dev/null || true', { encoding: 'utf8' });
  tmuxSniperRunning = out.includes('flop-sniper');
  tmuxFleetRunning = out.includes('flop-fleet');
} catch {}

let limits = null;
try {
  const res = await undiciFetch(`${FAUCET_ENDPOINT}/limits`, {
    dispatcher: agent,
    signal: AbortSignal.timeout(8_000),
  });
  if (res.ok) limits = await res.json();
} catch {}

const faucet = limits?.faucet || {};
const perClient = faucet.perClient || { ipGrantsPerDay: 3, ipRangeGrantsPerDay: 20, ipCooldownSeconds: 86400 };
const nextFreeAt = faucet.dailyCap?.nextFreeAt || null;
const secToOpen = nextFreeAt ? (Date.parse(nextFreeAt) - Date.now()) / 1000 : null;
const guidance = String(faucet.agent?.rewardGuidance || '');
const isScoredPhase = guidance ? !/opening is unscored|before the announced activation block/i.test(guidance) : null;

const pool = new ProxyPool({ includeDirect: true });
const poolSummary = pool.summary(perClient);

const claims = fs.existsSync(CLAIMS_FILE) ? JSON.parse(fs.readFileSync(CLAIMS_FILE, 'utf8')) : null;
const daemon = fs.existsSync(DAEMON_FILE) ? JSON.parse(fs.readFileSync(DAEMON_FILE, 'utf8')) : null;
const fleet = fs.existsSync(FLEET_FILE) ? JSON.parse(fs.readFileSync(FLEET_FILE, 'utf8')) : null;

let totalFlop = 0;
if (claims?.accounts) {
  for (const a of Object.values(claims.accounts)) totalFlop += Number(a.freeFlop || 0);
}

console.log(JSON.stringify({
  nowCst: fmtCst(new Date().toISOString()),
  sniperDaemon: tmuxSniperRunning ? 'RUNNING (session: flop-sniper)' : 'STOPPED',
  sniperSnapshot: daemon ? {
    state: daemon.state,
    gear: daemon.gear,
    updatedAtCst: fmtCst(daemon.updatedAt),
  } : null,
  fleetDaemon: tmuxFleetRunning ? 'RUNNING (session: flop-fleet)' : 'STOPPED',
  fleetSnapshot: fleet ? {
    mode: fleet.mode,
    concurrency: fleet.concurrency,
    activeWorkers: fleet.activeWorkers,
    refillConcurrency: fleet.refillConcurrency ?? null,
    refillInFlight: fleet.refillInFlight ?? 0,
    busyProxies: fleet.busyProxies,
    readyMinersPool: fleet.readyMinersPool,
    flopmeshReady: fleet.flopmeshReady ?? null,
    communityReady: fleet.communityReady ?? null,
    cooledProxies: fleet.cooledProxies ?? 0,
    fundedSpendableWallets: fleet.fundedSpendableWallets,
    voucherHolders: `${fleet.voucherHolders}/500`,
    totalAgentVouchers: fleet.totalAgentVouchers,
    totalFreeFlop: fleet.totalFreeFlop,
    pendingReclaims: fleet.pendingReclaims,
    refillSnowballPool: fleet.refillSnowballPool,
    totalSpendsOk: fleet.totalSpendsOk,
    totalRefillsOk: fleet.totalRefillsOk,
    totalReclaimsOk: fleet.totalReclaimsOk,
    updatedAtCst: fmtCst(fleet.updatedAt),
  } : null,
  faucetGate: {
    status: faucet.status || 'unknown',
    grantFlop: faucet.agent?.grantFlop ?? null,
    refillFlop: faucet.agent?.refillFlop ?? null,
    remainingFlop: faucet.dailyCap?.remainingFlop ?? null,
    limitFlop: faucet.dailyCap?.limitFlop ?? null,
    nextFreeAtCst: fmtCst(nextFreeAt),
    countdown: fmtDuration(secToOpen),
    perClient,
  },
  scoringPhase: {
    scoredActive: isScoredPhase,
  },
  sniperWallets: {
    total: claims?.total ?? 500,
    claimed: claims?.claimedCount ?? 0,
    unclaimed: claims?.unclaimedCount ?? 500,
    totalFlopSnapshot: Math.round(totalFlop * 1000) / 1000,
  },
  proxyPool: poolSummary,
}, null, 2));
