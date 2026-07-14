#!/usr/bin/env node
'use strict';

/**
 * cortex-adopt.cjs — close the harvest→ship loop.
 *
 * WHY ADOPTION-RATE MATTERS
 * Harvesting learnings is not improvement. A green supervisor that only appends
 * ledger rows while the pipeline stays byte-identical is a false positive.
 * Adoption-rate = distinct harvested items that reached status `applied` ÷
 * distinct harvested items. Green must mean the pipeline CHANGED — a real diff
 * landed (commit / file / config evidence), not a write to memory/.
 *
 * PURPOSE
 * SURFACE by default (read-only ranking of what should ship next). APPLY only
 * when explicitly gated (`apply --id=`) AFTER a human/higher agent made the
 * change — this module records the closed loop; it never edits source code.
 *
 * INVARIANTS
 * 1. Default subcommand is surface; apply never mutates application code.
 * 2. Never re-apply an item already `applied` (ledger) or evidenced in git.
 * 3. Fail-open: missing harvest files, no-git, lock contention → degrade,
 *    never throw out of main.
 * 4. Single-flight via lib/pid-lock.cjs + in-process mutex (residual
 *    cross-host races accepted: last writer wins on jsonl appends).
 *
 * SAFE-FAILURE DEGRADATION
 * - Missing jsonl/md source → empty harvest for that source.
 * - git absent/failing → skip commit-based dedup (ledger-only dedup).
 * - Lock held by a live pid → exit 0 with a skip notice.
 * - Malformed jsonl lines → drop line, keep going.
 * - Rate below CORTEX_ADOPT_MIN_RATE → alarm only (24h dedup); never block.
 */

const fs = require('fs');
const path = require('path');
const { execSync, spawnSync } = require('child_process');

const ROOT = path.join(__dirname, '..');
const MEM = path.join(ROOT, 'memory');
const { acquire, refresh, release, isLive } = require(path.join(ROOT, 'lib', 'pid-lock.cjs'));

/** Explicit harvest iteration order — never rely on object key order. */
const HARVEST_SOURCES = [
  { key: 'swarm-proposals', file: 'swarm-proposals.jsonl', type: 'jsonl' },
  { key: 'learnings', file: 'learnings.md', type: 'md' },
  { key: 'belief-updates', file: 'belief-updates.jsonl', type: 'jsonl' },
  { key: 'recursive-swarm-cycles', file: 'recursive-swarm-cycles.jsonl', type: 'jsonl' },
  { key: 'recursive-learn-cycles', file: 'recursive-learn-cycles.jsonl', type: 'jsonl' },
];

const LEDGER = path.join(MEM, 'cortex-adoptions.jsonl');
const HEALTH = path.join(MEM, 'cortex-adoption-health.json');
const ALARMS = path.join(MEM, 'cortex-alarms.jsonl');
const LOCK_PATH = path.join(MEM, 'cortex-adopt.lock');

/** Kind weights: stepping-stone / soft-failure clusters outrank generic noise. */
const KIND_WEIGHT = {
  dgm_stepping_stone: 100,
  soft_failure_cluster: 90,
  proposal: 50,
  belief_update: 40,
  learning: 35,
  cycle: 30,
  unknown: 10,
};

const DEFAULT_TOP = 8;
const DEFAULT_MIN_RATE = 0.15;
const ALARM_COOLDOWN_MS = 24 * 60 * 60 * 1000;
const STATUS_OK = new Set(['surfaced', 'applied', 'skipped']);
const KNOWN_CMDS = new Set(['surface', 'apply', 'rate']);

/** In-process mutex — pid-lock covers cross-process; this covers re-entrancy. */
let _held = false;

function nowIso() {
  return new Date().toISOString();
}

function safeRead(p, fallback = '') {
  try {
    return fs.readFileSync(p, 'utf8');
  } catch {
    return fallback;
  }
}

function readJsonl(p) {
  const text = safeRead(p, '');
  if (!text) return [];
  const out = [];
  for (const line of text.split(/\r?\n/)) {
    const s = line.trim();
    if (!s) continue;
    try {
      out.push(JSON.parse(s));
    } catch {
      /* drop malformed line, keep going */
    }
  }
  return out;
}

function appendJsonl(p, obj) {
  try {
    fs.mkdirSync(path.dirname(p), { recursive: true });
    fs.appendFileSync(p, JSON.stringify(obj) + '\n', 'utf8');
  } catch {
    /* fail-open */
  }
}

function safeWriteJson(p, obj) {
  try {
    fs.mkdirSync(path.dirname(p), { recursive: true });
    const tmp = `${p}.tmp.${process.pid}`;
    fs.writeFileSync(tmp, JSON.stringify(obj, null, 2) + '\n', 'utf8');
    fs.renameSync(tmp, p);
  } catch {
    /* fail-open */
  }
}

function sh(cmd) {
  try {
    return execSync(cmd, {
      cwd: ROOT,
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
      timeout: 15000,
      maxBuffer: 4 * 1024 * 1024,
    }).trim();
  } catch {
    return '';
  }
}

function parseArgs(argv) {
  const args = argv.slice(2);
  let cmd = 'surface';
  const flags = {};

  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (!a.startsWith('--')) {
      const low = String(a).trim().toLowerCase();
      if (KNOWN_CMDS.has(low)) cmd = low;
      continue;
    }
    const eq = a.indexOf('=');
    if (eq === -1) {
      const key = a.slice(2);
      const next = args[i + 1];
      if (next != null && !next.startsWith('--') && !KNOWN_CMDS.has(String(next).toLowerCase())) {
        flags[key] = next;
        i++;
      } else {
        flags[key] = true;
      }
    } else {
      flags[a.slice(2, eq)] = a.slice(eq + 1);
    }
  }

  return { cmd, flags };
}

function normalizeStatus(raw) {
  const norm = raw == null ? '' : String(raw).trim().toLowerCase();
  return { norm, ok: STATUS_OK.has(norm) };
}

function kindWeight(kind) {
  const k = String(kind || 'unknown').trim().toLowerCase();
  return Object.prototype.hasOwnProperty.call(KIND_WEIGHT, k) ? KIND_WEIGHT[k] : KIND_WEIGHT.unknown;
}

function itemId(source, raw) {
  if (raw.id != null && String(raw.id).trim()) return String(raw.id).trim();
  if (raw.learning_id != null && String(raw.learning_id).trim()) return String(raw.learning_id).trim();
  if (raw.cycle_id != null && String(raw.cycle_id).trim()) return String(raw.cycle_id).trim();
  if (source === 'learnings' && raw.n != null) return `L-${String(raw.n).padStart(3, '0')}`;
  // Content hash so re-reads of the same row always dedup to the same id.
  const basis = [source, raw.kind, raw.root_cause || raw.title || raw.fix || ''].join('|');
  let h = 0;
  for (let i = 0; i < basis.length; i++) h = ((h << 5) - h + basis.charCodeAt(i)) | 0;
  return `${source}-${(h >>> 0).toString(36)}`;
}

function keywordsFor(raw, id, title, kind) {
  const parts = [id, kind, raw.root_cause, raw.fix, raw.title, title, raw.belief, raw.update]
    .filter((x) => x != null && String(x).trim())
    .map((x) => String(x).toLowerCase().trim());
  return [...new Set(parts)];
}

function parseLearningsMd(text) {
  const items = [];
  const re = /(?:^|\n)\s*(?:[-*]\s+)?(?:#{1,3}\s*)?(L-(\d{3,}))\s*[:.\-–—]?\s*([^\n]*)/gi;
  let m;
  while ((m = re.exec(text)) !== null) {
    const id = m[1].toUpperCase();
    const title = (m[3] || '').trim() || id;
    const after = text.slice(m.index + m[0].length);
    const next = after.search(/\n\s*(?:[-*]\s+)?(?:#{1,3}\s*)?L-\d{3,}/i);
    const body = (next === -1 ? after : after.slice(0, next)).trim().slice(0, 400);
    items.push({ id, n: Number(m[2]), ts: null, kind: 'learning', title, fix: body, root_cause: title });
  }
  return items;
}

function expandCycleRows(raw) {
  const parentTs = raw.ts || raw.timestamp || raw.at || null;
  const expanded = [];
  for (const key of ['outcomes', 'learnings', 'proposals', 'items', 'fixes']) {
    if (!Array.isArray(raw[key])) continue;
    for (const entry of raw[key]) {
      if (typeof entry === 'string') {
        expanded.push({ ts: parentTs, kind: 'cycle', title: entry.slice(0, 200), fix: entry });
      } else if (entry && typeof entry === 'object') {
        expanded.push({ ...entry, ts: entry.ts || entry.timestamp || parentTs, kind: entry.kind || 'cycle' });
      }
    }
  }
  return expanded.length ? expanded : [raw];
}

function defaultKind(sourceKey, raw) {
  if (raw.kind) return String(raw.kind).trim();
  if (sourceKey === 'belief-updates') return 'belief_update';
  if (sourceKey.includes('cycle')) return 'cycle';
  if (sourceKey === 'swarm-proposals') return 'proposal';
  if (sourceKey === 'learnings') return 'learning';
  return 'unknown';
}

function harvestRowToItem(sourceKey, raw) {
  if (!raw || typeof raw !== 'object') return null;
  const kind = defaultKind(sourceKey, raw);
  const id = itemId(sourceKey, { ...raw, kind });
  const title =
    raw.title ||
    raw.root_cause ||
    raw.belief ||
    (raw.fix ? String(raw.fix).slice(0, 80) : '') ||
    (raw.update ? String(raw.update).slice(0, 80) : '') ||
    id;
  const ts = raw.ts || raw.timestamp || raw.at || null;
  return {
    id,
    source: sourceKey,
    kind,
    title: String(title).trim().slice(0, 200),
    root_cause: raw.root_cause || raw.belief || '',
    fix: raw.fix || raw.action || raw.update || '',
    ts,
    keywords: keywordsFor(raw, id, title, kind),
  };
}

function harvestAll() {
  const byId = new Map();
  for (const src of HARVEST_SOURCES) {
    const fp = path.join(MEM, src.file);
    const rows = src.type === 'md' ? parseLearningsMd(safeRead(fp, '')) : readJsonl(fp);
    for (const raw of rows) {
      const candidates = src.key.includes('cycle') ? expandCycleRows(raw) : [raw];
      for (const cand of candidates) {
        const item = harvestRowToItem(src.key, cand);
        if (!item) continue;
        const prev = byId.get(item.id);
        if (!prev || (item.ts && (!prev.ts || String(item.ts) > String(prev.ts)))) {
          byId.set(item.id, item);
        }
      }
    }
  }
  return [...byId.values()];
}

function ledgerById() {
  const map = new Map();
  for (const row of readJsonl(LEDGER)) {
    if (!row || row.id == null) continue;
    const { norm, ok } = normalizeStatus(row.status);
    if (!ok) continue;
    const id = String(row.id).trim();
    const prev = map.get(id);
    // 'applied' is terminal and always wins; otherwise newest row wins.
    if (
      !prev ||
      norm === 'applied' ||
      (prev.status !== 'applied' && String(row.ts || '') >= String(prev.ts || ''))
    ) {
      map.set(id, { ...row, id, status: norm });
    }
  }
  return map;
}

function sanitizeGitSince(ts) {
  const since = String(ts).trim();
  if (!/^\d{4}-\d{2}-\d{2}([T ][0-9:.]+(Z|[+-][0-9:]+)?)?$/i.test(since)) return null;
  return since;
}

/** One git spawn per distinct since-date, not per item. */
const _gitLogCache = new Map();

function gitLogSince(since) {
  const clean = sanitizeGitSince(since);
  if (!clean) return '';
  const day = clean.slice(0, 10);
  if (_gitLogCache.has(day)) return _gitLogCache.get(day);
  let out = '';
  try {
    const r = spawnSync('git', ['log', '--oneline', `--since=${day}`], {
      cwd: ROOT,
      encoding: 'utf8',
      timeout: 15000,
      maxBuffer: 4 * 1024 * 1024,
    });
    if (!r.error && r.status === 0) out = (r.stdout || '').trim();
  } catch {
    /* no-git → ledger-only dedup */
  }
  _gitLogCache.set(day, out);
  return out;
}

function gitNeedles(item) {
  return [...new Set([item.id, ...(item.keywords || [])])]
    .map((k) => String(k).toLowerCase().trim())
    .filter((k) => k.length >= 3);
}

function gitEvidenceFor(item) {
  if (!item.ts) return null;
  const log = gitLogSince(item.ts);
  if (!log) return null;
  const needles = gitNeedles(item);
  if (!needles.length) return null;
  for (const line of log.split(/\r?\n/)) {
    const lower = line.toLowerCase();
    if (!lower.trim()) continue;
    if (needles.some((n) => lower.includes(n))) {
      const hash = line.split(/\s+/)[0];
      return hash || line.slice(0, 40);
    }
  }
  return null;
}

function isApplied(item, ledger) {
  const row = ledger.get(item.id);
  if (row && row.status === 'applied') return true;
  try {
    return gitEvidenceFor(item) != null;
  } catch {
    return false;
  }
}

/** Fold git-evidenced items into the ledger so they never resurface. */
function reconcileGitApplied(harvested, ledger) {
  for (const item of harvested) {
    const row = ledger.get(item.id);
    if (row && row.status === 'applied') continue;
    const evidence = gitEvidenceFor(item);
    if (!evidence) continue;
    const appliedRow = {
      ts: nowIso(),
      source: item.source,
      id: item.id,
      title: item.title,
      status: 'applied',
      evidence: `git:${evidence}`,
      before: null,
      after: null,
    };
    appendJsonl(LEDGER, appliedRow);
    ledger.set(item.id, appliedRow);
  }
}

function scoreItem(item, now = Date.now()) {
  const w = kindWeight(item.kind);
  let recency = 5; // unknown-ts middle ground: neither buried nor top
  if (item.ts) {
    const t = Date.parse(item.ts);
    if (!Number.isNaN(t)) {
      const ageDays = Math.max(0, (now - t) / 86400000);
      recency = Math.max(0, 50 - ageDays);
    }
  }
  return w + recency;
}

function computeHealth(harvested, ledger) {
  const appliedIds = new Set();
  const surfacedIds = new Set();
  const unapplied = [];

  for (const item of harvested) {
    if (isApplied(item, ledger)) {
      appliedIds.add(item.id);
      continue;
    }
    const row = ledger.get(item.id);
    if (row && row.status === 'surfaced') surfacedIds.add(item.id);
    unapplied.push(item);
  }

  // Oldest first → staleUnapplied names the longest-rotting items.
  unapplied.sort((a, b) => {
    const ta = a.ts ? Date.parse(a.ts) : 0;
    const tb = b.ts ? Date.parse(b.ts) : 0;
    if (ta !== tb) return ta - tb;
    return String(a.id).localeCompare(String(b.id));
  });

  const harvestedN = harvested.length;
  const appliedN = appliedIds.size;
  const rate = harvestedN === 0 ? 0 : appliedN / harvestedN;

  return {
    harvested: harvestedN,
    applied: appliedN,
    surfaced: surfacedIds.size,
    rate: Math.round(rate * 10000) / 10000,
    staleUnapplied: unapplied.slice(0, 10).map((x) => x.id),
    lastRun: nowIso(),
    _unapplied: unapplied,
  };
}

function writeHealth(health) {
  const { _unapplied, ...pub } = health;
  safeWriteJson(HEALTH, pub);
  return pub;
}

function recentAlarmExists(kind, withinMs) {
  const rows = readJsonl(ALARMS);
  const cutoff = Date.now() - withinMs;
  for (let i = rows.length - 1; i >= 0 && i >= rows.length - 50; i--) {
    const row = rows[i];
    if (!row || row.kind !== kind) continue;
    const t = Date.parse(row.ts);
    if (!Number.isNaN(t) && t >= cutoff) return true;
  }
  return false;
}

function maybeAlarm(health) {
  const minRate = Number(process.env.CORTEX_ADOPT_MIN_RATE);
  const threshold = Number.isFinite(minRate) ? minRate : DEFAULT_MIN_RATE;
  if (health.harvested === 0) return;
  if (health.rate >= threshold) return;
  if (recentAlarmExists('harvesting-without-applying', ALARM_COOLDOWN_MS)) return;
  appendJsonl(ALARMS, {
    ts: nowIso(),
    kind: 'harvesting-without-applying',
    rate: health.rate,
    threshold,
    harvested: health.harvested,
    applied: health.applied,
    staleUnapplied: health.staleUnapplied,
  });
}

function withLock(fn) {
  if (_held) return fn();

  let got = false;
  try {
    got = !!acquire(LOCK_PATH);
    if (!got && typeof isLive === 'function' && !isLive(LOCK_PATH)) {
      got = !!acquire(LOCK_PATH); // stale lock — one retry
    }
  } catch {
    got = false;
  }

  if (!got) return { skipped: true, reason: 'lock-held' };

  _held = true;
  try {
    try {
      refresh(LOCK_PATH);
    } catch {
      /* refresh optional */
    }
    return fn();
  } finally {
    _held = false;
    try {
      release(LOCK_PATH);
    } catch {
      /* fail-open */
    }
  }
}

function cmdSurface(flags) {
  const topN = Math.max(1, parseInt(flags.top, 10) || DEFAULT_TOP);
  const asJson = !!flags.json;

  return withLock(() => {
    const harvested = harvestAll();
    const ledger = ledgerById();
    reconcileGitApplied(harvested, ledger);

    const unapplied = harvested.filter((item) => !isApplied(item, ledger));
    unapplied.sort((a, b) => scoreItem(b) - scoreItem(a));
    const top = unapplied.slice(0, topN);

    for (const item of top) {
      const prev = ledger.get(item.id);
      if (prev && (prev.status === 'applied' || prev.status === 'surfaced')) continue;
      const row = {
        ts: nowIso(),
        source: item.source,
        id: item.id,
        title: item.title,
        status: 'surfaced',
        evidence: null,
        before: null,
        after: null,
      };
      appendJsonl(LEDGER, row);
      ledger.set(item.id, row);
    }

    const health = computeHealth(harvested, ledger);
    const pub = writeHealth(health);
    maybeAlarm(health);

    const report = {
      cmd: 'surface',
      adoptionRate: pub.rate,
      health: pub,
      next: top.map((item) => ({
        id: item.id,
        source: item.source,
        kind: item.kind,
        title: item.title,
        score: Math.round(scoreItem(item) * 10) / 10,
        why:
          `kind_weight=${kindWeight(item.kind)}` +
          (item.ts ? `; ts=${item.ts}` : '; ts=unknown') +
          (item.root_cause ? `; root_cause=${String(item.root_cause).slice(0, 80)}` : '') +
          (item.fix ? `; fix=${String(item.fix).slice(0, 80)}` : ''),
      })),
    };

    if (asJson) {
      process.stdout.write(JSON.stringify(report, null, 2) + '\n');
    } else {
      const lines = [
        'CORTEX adoption — SURFACE (read-only)',
        `rate=${pub.rate} applied=${pub.applied}/${pub.harvested} surfaced=${pub.surfaced}`,
        `staleUnapplied=${pub.staleUnapplied.join(', ') || '(none)'}`,
        '',
        `Top ${top.length} to ship next:`,
      ];
      top.forEach((item, i) => {
        lines.push(
          `  ${i + 1}. [${item.id}] (${item.kind}) ${item.title}`,
          `     score=${Math.round(scoreItem(item) * 10) / 10} source=${item.source}`,
          `     why: weight=${kindWeight(item.kind)} recency_ts=${item.ts || 'n/a'}`,
        );
        if (item.fix) lines.push(`     fix: ${String(item.fix).slice(0, 120)}`);
      });
      if (!top.length) lines.push('  (no unapplied harvest items)');
      process.stdout.write(lines.join('\n') + '\n');
    }
    return report;
  });
}

function cmdApply(flags) {
  const id = flags.id != null && flags.id !== true ? String(flags.id).trim() : '';
  if (!id) {
    process.stderr.write('apply requires --id=<id>\n');
    return { ok: false, error: 'missing-id' };
  }

  const evidence = flags.evidence != null && flags.evidence !== true ? String(flags.evidence) : null;
  const before = flags.before != null && flags.before !== true ? String(flags.before) : null;
  const after = flags.after != null && flags.after !== true ? String(flags.after) : null;
  const asJson = !!flags.json;

  return withLock(() => {
    const harvested = harvestAll();
    const ledger = ledgerById();
    reconcileGitApplied(harvested, ledger);

    const item = harvested.find((h) => h.id === id) || {
      id,
      source: 'manual',
      kind: 'unknown',
      title: id,
      ts: null,
      keywords: [id],
    };

    if (isApplied(item, ledger)) {
      const msg = { ok: false, error: 'already-applied', id };
      if (asJson) process.stdout.write(JSON.stringify(msg, null, 2) + '\n');
      else process.stdout.write(`skip: ${id} already applied\n`);
      writeHealth(computeHealth(harvested, ledger));
      return msg;
    }

    if (!evidence) {
      process.stderr.write(`warn: apply ${id} without --evidence= (loop weakly closed)\n`);
    }

    const appliedRow = {
      ts: nowIso(),
      source: item.source,
      id: item.id,
      title: item.title,
      status: 'applied',
      evidence,
      before,
      after,
    };
    appendJsonl(LEDGER, appliedRow);
    ledger.set(item.id, appliedRow);

    const health = computeHealth(harvested, ledger);
    const pub = writeHealth(health);
    maybeAlarm(health);

    const out = { ok: true, id, status: 'applied', evidence, before, after, health: pub };
    if (asJson) process.stdout.write(JSON.stringify(out, null, 2) + '\n');
    else {
      process.stdout.write(
        `applied ${id}` + (evidence ? ` evidence=${evidence}` : '') + ` rate=${pub.rate}\n`,
      );
    }
    return out;
  });
}

function cmdRate(flags) {
  const asJson = !!flags.json;
  return withLock(() => {
    const harvested = harvestAll();
    const ledger = ledgerById();
    reconcileGitApplied(harvested, ledger);
    const health = computeHealth(harvested, ledger);
    const pub = writeHealth(health);
    maybeAlarm(health);
    if (asJson) {
      process.stdout.write(JSON.stringify(pub, null, 2) + '\n');
    } else {
      process.stdout.write(
        `adoption-rate=${pub.rate} applied=${pub.applied}/${pub.harvested}` +
          ` staleUnapplied=[${pub.staleUnapplied.join(', ')}]\n`,
      );
    }
    return pub;
  });
}

function main() {
  try {
    const { cmd, flags } = parseArgs(process.argv);
    let result;
    if (cmd === 'apply') result = cmdApply(flags);
    else if (cmd === 'rate') result = cmdRate(flags);
    else result = cmdSurface(flags);

    if (result && result.skipped) {
      if (flags.json) process.stdout.write(JSON.stringify(result, null, 2) + '\n');
      else process.stdout.write(`cortex-adopt skipped: ${result.reason}\n`);
    }
  } catch (err) {
    try {
      process.stderr.write(`cortex-adopt error: ${err && err.message ? err.message : err}\n`);
    } catch {
      /* ignore */
    }
    process.exitCode = 0; // fail-open: never break the supervisor chain
  }
}

if (require.main === module) main();

module.exports = {
  harvestAll,
  computeHealth,
  isApplied,
  scoreItem,
  reconcileGitApplied,
  readJsonl,
  appendJsonl,
  safeRead,
  sh,
  main,
};
