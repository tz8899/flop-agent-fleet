import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { Keyring } from '@polkadot/keyring';
import { cryptoWaitReady, signatureVerify } from '@polkadot/util-crypto';
import { d10AgentClaimMessage } from '@flop-labs/sdk';

const ROOT = process.env.FLOP_ROOT || path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const VAULT_FILE = path.join(ROOT, 'vault', 'wallets.json');
const PUB_FILE = path.join(ROOT, 'state', 'addresses.json');

const targetCount = Number(process.argv[2] || 500);
await cryptoWaitReady();
const kr = new Keyring({ type: 'ed25519', ss58Format: 42 });

let existing = [];
if (fs.existsSync(VAULT_FILE)) {
  const parsed = JSON.parse(fs.readFileSync(VAULT_FILE, 'utf8'));
  existing = parsed.wallets || [];
}

if (existing.length >= targetCount) {
  console.log(JSON.stringify({ status: 'already_exists', count: existing.length, first: existing[0]?.ss58, last: existing[existing.length - 1]?.ss58 }));
  process.exit(0);
}

const seen = new Set(existing.map(w => w.ss58));
const wallets = [...existing];
const nowIso = new Date().toISOString();

while (wallets.length < targetCount) {
  const idx = wallets.length + 1;
  const slot = 'a' + String(idx).padStart(3, '0');
  const seed = crypto.randomBytes(32);
  const pair = kr.addFromSeed(seed);
  if (seen.has(pair.address)) continue;

  // Self-verify D10 signing compatibility
  const testMsg = new TextEncoder().encode(d10AgentClaimMessage(pair.address, String(Date.now())));
  const sig = pair.sign(testMsg);
  if (sig.length !== 64 || !signatureVerify(testMsg, sig, pair.publicKey).isValid) {
    throw new Error(`Self-verify failed on ${slot}`);
  }

  seen.add(pair.address);
  wallets.push({
    id: idx,
    slot,
    type: 'ed25519',
    ss58Format: 42,
    ss58: pair.address,
    publicKey: '0x' + Buffer.from(pair.publicKey).toString('hex'),
    seedHex: '0x' + seed.toString('hex'),
    createdAt: nowIso,
  });
}

fs.mkdirSync(path.dirname(VAULT_FILE), { recursive: true, mode: 0o700 });
fs.chmodSync(path.dirname(VAULT_FILE), 0o700);
const tmpVault = VAULT_FILE + '.tmp';
fs.writeFileSync(tmpVault, JSON.stringify({
  version: 1,
  chain: 'FLOP Testnet',
  ss58Format: 42,
  keyType: 'ed25519',
  count: wallets.length,
  createdAt: nowIso,
  wallets,
}, null, 2), { mode: 0o600 });
fs.renameSync(tmpVault, VAULT_FILE);
fs.chmodSync(VAULT_FILE, 0o600);

const pubList = wallets.map(({ id, slot, ss58, publicKey, createdAt }) => ({ id, slot, ss58, publicKey, createdAt }));
fs.mkdirSync(path.dirname(PUB_FILE), { recursive: true });
fs.writeFileSync(PUB_FILE, JSON.stringify({ count: pubList.length, createdAt: nowIso, addresses: pubList }, null, 2), { mode: 0o644 });

const pubHash = crypto.createHash('sha256').update(pubList.map(x => x.ss58).join('\n')).digest('hex');
console.log(JSON.stringify({
  status: 'generated',
  count: wallets.length,
  first: { slot: wallets[0].slot, ss58: wallets[0].ss58 },
  last: { slot: wallets[wallets.length - 1].slot, ss58: wallets[wallets.length - 1].ss58 },
  addressesSha256: pubHash,
}));
