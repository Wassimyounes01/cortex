#!/usr/bin/env node
'use strict';
/**
 * CORTEX — health-gated supervisor for learning / RL / optimization modules.
 *
 * Why: modules can exit 0 while producing no learning signal (silent no-op).
 * Cortex snapshots ledger state, pid-locks per module, runs the step, verifies
 * real output growth/freshness, retries once on silent no-op, and refuses to
 * report success unless verify() passes. Alarms + health are always written.
 *
 * Usage:
 *   node scripts/cortex.cjs run [--only=a,b] [--dry]
 *   node scripts/cortex.cjs preflight [--target DIR]
 *   node scripts/cortex.cjs --help
 */

const fs = require('fs');
const path = require('path');
const { spawnSync } = require('child_process');
const { pidAlive, readLock, isLive, acquire, release, refresh } = require('../lib/pid-lock.cjs');

// CORTEX_ROOT lets a host (e.g. a megacycle) point the supervisor at a live repo's
// modules + ledgers; defaults to the repo this file ships in (standalone white-label).
const ROOT = process.env.CORTEX_ROOT || path.join(__dirname, '..');
const MEM = path.join(ROOT, 'memory');
const RUNS_PATH = path.join(MEM, 'cortex-runs.jsonl');
const ALARMS_PATH = path.join(MEM, 'cortex-alarms.jsonl');
const HEALTH_PATH = path.join(MEM, 'cortex-health.json');
const PREFLIGHT_PATH = path.join(MEM, 'cortex-preflight.json');
const HEALTH_LOCK = path.join(MEM, 'cortex-health.lock');
const DEFAULT_TIMEOUT_MS = 45 * 60 * 1000;
const FRESH_MS = 60 * 60 * 1000;

process.env.FUSION_ROLE = 'background'; // child work routes grok-solo

/** @type {{name:string,cmd:string[],verifyFile:string,verify:Function,timeoutMs?:number,enabled?:boolean}[]} */
const MODULE_REGISTRY = [
  {
    name: 'self-play',
    enabled: true,
    cmd: ['node', 'examples/self-play.js'],
    verifyFile: 'examples/.cortex/self-play.jsonl',
    timeoutMs: DEFAULT_TIMEOUT_MS,
    verify(pre, post) {
      const abs = path.join(ROOT, this.verifyFile);
      const lines = readJsonl(abs);
      if (!lines.length) return false;
      let obj;
      try {
        obj = JSON.parse(lines[lines.length - 1]);
      } catch (_) {
        return false;
      }
      const st = safeStat(abs);
      return isFreshTs(obj, st && st.mtimeMs, FRESH_MS) && Number(obj.episodes_total) > 0;
    },
  },
  {
    name: 'recursive-learn',
    enabled: true,
    cmd: ['node', 'examples/recursive-learn.js'],
    verifyFile: 'examples/.cortex/recursive-learn.jsonl',
    timeoutMs: DEFAULT_TIMEOUT_MS,
    verify(pre, post) {
      return (post.lineCount || 0) > (pre.lineCount || 0);
    },
  },
];

const MODULE_BY_NAME = new Map(MODULE_REGISTRY.map((m) => [m.name, m]));

// ---------- helpers ----------

function ensureDir(dirPath) {
  try {
    fs.mkdirSync(dirPath, { recursive: true });
  } catch (_) {}
}

function ensureMem() {
  ensureDir(MEM);
}

function safeStat(p) {
  try {
    return fs.statSync(p);
  } catch (_) {
    return null;
  }
}

function readJsonl(filePath) {
  try {
    const raw = fs.readFileSync(filePath, 'utf8');
    if (!raw) return [];
    return raw.split(/\r?\n/).filter((l) => l.trim().length > 0);
  } catch (_) {
    return [];
  }
}

function jsonlAppend(filePath, obj) {
  ensureDir(path.dirname(filePath));
  fs.appendFileSync(filePath, JSON.stringify(obj) + '\n', 'utf8');
}

function atomicWriteJson(filePath, obj) {
  ensureDir(path.dirname(filePath));
  const tmp = filePath + '.tmp.' + process.pid + '.' + Date.now();
  fs.writeFileSync(tmp, JSON.stringify(obj, null, 2) + '\n', 'utf8');
  try {
    fs.renameSync(tmp, filePath);
  } catch (_) {
    try {
      fs.unlinkSync(filePath);
    } catch (_2) {}
    fs.renameSync(tmp, filePath);
  }
}

function sleepMsSync(ms) {
  // true blocking sleep, no CPU spin
  try {
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
  } catch (_) {
    const end = Date.now() + ms;
    while (Date.now() < end) {}
  }
}

function isFreshTs(obj, fallbackMtimeMs, maxAgeMs) {
  let ts = obj && (obj.ts ?? obj.timestamp ?? obj.t ?? obj.at);
  if (ts == null) ts = fallbackMtimeMs;
  if (ts == null) return false;
  let ms = typeof ts === 'string' ? Date.parse(ts) : Number(ts);
  if (!Number.isFinite(ms)) return false;
  if (ms > 0 && ms < 1e12) ms *= 1000; // epoch-seconds ledgers
  return Date.now() - ms < maxAgeMs;
}

function lastEpisodes(lines) {
  for (let i = lines.length - 1; i >= 0; i--) {
    try {
      const o = JSON.parse(lines[i]);
      if (o && typeof o.episodes_total === 'number') return o.episodes_total;
    } catch (_) {}
  }
  return 0;
}

function snapshotAtRoot(targetRoot, verifyFile) {
  const abs = path.join(targetRoot, verifyFile);
  const st = safeStat(abs);
  const lines = st ? readJsonl(abs) : [];
  return {
    lineCount: lines.length,
    mtimeMs: st ? st.mtimeMs : 0,
    episodes: lastEpisodes(lines),
  };
}

function snapshot(verifyFile) {
  return snapshotAtRoot(ROOT, verifyFile);
}

function lockPathFor(name) {
  return path.join(MEM, 'cortex-' + name + '.lock');
}

function scriptPathFromCmd(cmd) {
  for (let i = 1; i < cmd.length; i++) {
    const part = cmd[i];
    if (part && !part.startsWith('-')) return part;
  }
  return cmd[1] || '';
}

// ---------- health file (no silent wipe on corrupt parse) ----------

/** Cross-process gate for the health file; atomic rename is the last line of defense. */
function withHealthFileLock(fn) {
  let held = false;
  try {
    for (let i = 0; i < 40 && !held; i++) {
      if (!isLive(HEALTH_LOCK)) {
        // ASSUMED: acquire(lockPath, meta?) -> truthy when the lock was taken
        held = !!acquire(HEALTH_LOCK, { pid: process.pid, owner: 'cortex-health' });
      }
      if (!held) sleepMsSync(50);
    }
    if (!held) {
      try {
        jsonlAppend(ALARMS_PATH, {
          ts: new Date().toISOString(),
          type: 'health-lock-busy',
          detail: 'proceeding without exclusive health lock; atomic rename only',
        });
      } catch (_) {}
    }
    return fn();
  } finally {
    if (held) {
      try {
        release(HEALTH_LOCK);
      } catch (_) {}
    }
  }
}

/** Load health map; never let a corrupt file get silently replaced by {} without quarantine. */
function loadHealthMap() {
  const st = safeStat(HEALTH_PATH);
  if (!st) return { map: {}, corrupt: false };
  let raw;
  try {
    raw = fs.readFileSync(HEALTH_PATH, 'utf8');
  } catch (_) {
    return { map: {}, corrupt: false };
  }
  if (!raw.trim()) return { map: {}, corrupt: false };
  try {
    const parsed = JSON.parse(raw);
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return { map: null, corrupt: true };
    return { map: parsed, corrupt: false };
  } catch (_) {
    return { map: null, corrupt: true };
  }
}

function writeModuleHealth(name, entry) {
  withHealthFileLock(() => {
    const loaded = loadHealthMap();
    let map;
    if (loaded.corrupt) {
      const q = HEALTH_PATH + '.corrupt.' + Date.now();
      try {
        fs.renameSync(HEALTH_PATH, q);
      } catch (_) {
        try {
          fs.copyFileSync(HEALTH_PATH, q);
        } catch (_2) {}
      }
      jsonlAppend(ALARMS_PATH, {
        ts: new Date().toISOString(),
        type: 'health-parse-fail',
        quarantined: q,
        detail: 'refused silent empty overwrite of cortex-health.json',
      });
      map = {};
    } else {
      map = loaded.map || {};
    }
    map[name] = entry;
    atomicWriteJson(HEALTH_PATH, map);
  });
}

// ---------- CLI ----------

function parseArgs(argv) {
  const out = { cmd: null, only: null, dry: false, target: ROOT, help: false };
  let targetNext = false;
  for (const raw of argv.slice(2)) {
    const a = String(raw);
    if (targetNext) {
      out.target = path.resolve(a);
      targetNext = false;
      continue;
    }
    if (a === '--help' || a === '-h') out.help = true;
    else if (a === '--dry') out.dry = true;
    else if (a.startsWith('--only='))
      out.only = a.slice('--only='.length).split(',').map((s) => s.trim()).filter(Boolean);
    else if (a === '--target') targetNext = true;
    else if (a.startsWith('--target=')) out.target = path.resolve(a.slice('--target='.length).trim());
    else if (!a.startsWith('-') && out.cmd == null) out.cmd = a;
  }
  return out;
}

function selectedModules(only) {
  const enabled = MODULE_REGISTRY.filter((m) => m.enabled !== false);
  if (!only || !only.length) return enabled.slice();
  const want = new Set(only);
  for (const name of want) {
    if (!MODULE_BY_NAME.has(name)) console.error('[cortex] unknown module in --only (skipped):', name);
  }
  return enabled.filter((m) => want.has(m.name));
}

// ---------- run ----------

function runOneAttempt(mod, env) {
  const r = spawnSync(mod.cmd[0], mod.cmd.slice(1), {
    cwd: ROOT,
    env,
    encoding: 'utf8',
    timeout: mod.timeoutMs || DEFAULT_TIMEOUT_MS,
    windowsHide: true,
    maxBuffer: 16 * 1024 * 1024,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const timedOut = !!(r.error && r.error.code === 'ETIMEDOUT');
  const exitCode = timedOut ? 124 : r.status == null ? (r.signal ? 128 : 1) : r.status;
  return {
    exitCode,
    timedOut,
    signal: r.signal || null,
    error: r.error ? String(r.error.message || r.error) : null,
  };
}

function runVerify(mod, pre, post) {
  try {
    return { ok: !!mod.verify.call(mod, pre, post), verifyError: null };
  } catch (e) {
    return { ok: false, verifyError: String((e && e.message) || e) };
  }
}

function runModules(opts) {
  ensureMem();
  const env = { ...process.env, FUSION_ROLE: 'background' };
  const mods = selectedModules(opts.only);
  if (!mods.length) {
    console.log('[cortex] no modules selected');
    return 0;
  }
  const results = [];

  for (const mod of mods) {
    const pre = snapshot(mod.verifyFile);
    const lp = lockPathFor(mod.name);
    const summary = {
      ts: new Date().toISOString(),
      module: mod.name,
      dry: !!opts.dry,
      cmd: mod.cmd,
      pre,
      post: null,
      attempts: [],
      status: 'ok',
      producedOutput: false,
      detail: '',
    };

    if (opts.dry) {
      // plan only — no spawn, no ledger/health mutation
      console.log('[cortex:dry]', mod.name, mod.cmd.join(' '), 'pre=' + JSON.stringify(pre));
      summary.detail = 'dry-run plan only';
      results.push(summary);
      continue;
    }

    if (isLive(lp)) {
      const lk = readLock(lp);
      summary.status = 'degraded';
      summary.detail = 'skipped: live pid-lock held by pid=' + (lk && lk.pid);
    } else if (!acquire(lp, { pid: process.pid, owner: 'cortex', module: mod.name })) {
      summary.status = 'degraded';
      summary.detail = 'skipped: could not acquire pid-lock';
    } else {
      try {
        let verified = false;
        let lastAttempt = null;

        for (let attempt = 1; attempt <= 2; attempt++) {
          try {
            refresh(lp);
          } catch (_) {}
          const att = runOneAttempt(mod, env);
          lastAttempt = att;
          const post = snapshot(mod.verifyFile);
          const { ok: okVerify, verifyError } = runVerify(mod, pre, post);
          summary.post = post;
          summary.attempts.push({
            attempt,
            exitCode: att.exitCode,
            timedOut: att.timedOut,
            signal: att.signal,
            error: att.error,
            verified: okVerify,
            verifyError,
          });
          if (att.exitCode === 0 && okVerify) {
            verified = true;
            break;
          }
          if (att.exitCode === 0 && !okVerify) {
            console.log('[cortex] SILENT NO-OP', mod.name, 'attempt', attempt);
            continue; // retry once
          }
          break; // non-zero exit — don't retry
        }

        if (verified) {
          summary.status = 'ok';
          summary.producedOutput = true;
          summary.detail = 'exit0 + verify passed';
        } else if (lastAttempt && lastAttempt.exitCode === 0) {
          summary.status = 'degraded';
          summary.detail = 'silent no-op after retry (exit0 but verify failed)';
        } else {
          summary.status = 'failed';
          summary.detail =
            'non-zero exit' +
            (lastAttempt ? ' code=' + lastAttempt.exitCode : '') +
            (lastAttempt && lastAttempt.timedOut ? ' (timeout)' : '') +
            (lastAttempt && lastAttempt.error ? ' err=' + lastAttempt.error : '');
        }
      } finally {
        try {
          release(lp);
        } catch (_) {}
      }
    }

    if (summary.status !== 'ok') {
      jsonlAppend(ALARMS_PATH, {
        ts: summary.ts,
        module: mod.name,
        status: summary.status,
        detail: summary.detail,
        attempts: summary.attempts,
      });
    }
    jsonlAppend(RUNS_PATH, summary);
    writeModuleHealth(mod.name, {
      status: summary.status,
      lastRun: summary.ts,
      producedOutput: summary.producedOutput,
      detail: summary.detail,
    });
    console.log('[cortex]', mod.name, summary.status, '—', summary.detail);
    results.push(summary);
  }

  return results.some((r) => !r.dry && r.status !== 'ok') ? 1 : 0;
}

// ---------- preflight (READ-ONLY except its own report) ----------

function fmtAge(ms) {
  if (ms == null) return 'n/a';
  if (ms < 0) return '0s';
  const s = Math.floor(ms / 1000);
  if (s < 60) return s + 's';
  const m = Math.floor(s / 60);
  if (m < 60) return m + 'm';
  const h = Math.floor(m / 60);
  if (h < 48) return h + 'h';
  return Math.floor(h / 24) + 'd';
}

function preflight(targetRoot) {
  const target = path.resolve(targetRoot || ROOT);
  const report = { ts: new Date().toISOString(), target, modules: [], locks: [], opportunities: [] };

  for (const mod of MODULE_REGISTRY) {
    const scriptRel = scriptPathFromCmd(mod.cmd);
    const scriptPresent = !!safeStat(path.join(target, scriptRel));
    const snap = snapshotAtRoot(target, mod.verifyFile);
    const ledgerSt = safeStat(path.join(target, mod.verifyFile));
    const lastOut = ledgerSt ? ledgerSt.mtimeMs : null;
    const age = lastOut ? Date.now() - lastOut : null;
    const entry = {
      name: mod.name,
      enabled: mod.enabled !== false,
      script: scriptRel,
      scriptPresent,
      ledger: mod.verifyFile,
      ledgerPresent: !!ledgerSt,
      lineCount: snap.lineCount,
      lastProducedOutput: lastOut ? new Date(lastOut).toISOString() : null,
      staleness: fmtAge(age),
      stalenessMs: age,
      episodes: snap.episodes,
      emptyReward: snap.lineCount === 0 || (mod.name === 'self-play' && !(snap.episodes > 0)),
    };
    report.modules.push(entry);

    const lp = path.join(target, 'memory', 'cortex-' + mod.name + '.lock');
    if (safeStat(lp)) {
      let lk = null;
      try {
        lk = readLock(lp);
      } catch (_) {}
      const pid = (lk && lk.pid) || null;
      const alive = pid != null ? !!pidAlive(pid) : false;
      let live = alive;
      try {
        live = !!isLive(lp);
      } catch (_) {}
      const lockInfo = { module: mod.name, lock: path.relative(target, lp), pid, pidAlive: alive, isLive: live, wedged: !live && !alive };
      report.locks.push(lockInfo);
      if (lockInfo.wedged) {
        report.opportunities.push({
          rank: 1,
          kind: 'wedged-lock',
          module: mod.name,
          detail: 'dead-PID lock at ' + lockInfo.lock + ' pid=' + pid,
        });
      }
    }

    if (!scriptPresent) {
      report.opportunities.push({ rank: 4, kind: 'missing-script', module: mod.name, detail: 'script missing: ' + scriptRel });
    }
    if (entry.emptyReward) {
      report.opportunities.push({ rank: 3, kind: 'empty-reward', module: mod.name, detail: 'ledger empty or episodes_total==0' });
    } else if (age != null && age > FRESH_MS) {
      report.opportunities.push({ rank: 2, kind: 'stale-module', module: mod.name, detail: 'last output age ' + entry.staleness });
    }
  }

  report.opportunities.sort((a, b) => a.rank - b.rank || String(a.module).localeCompare(String(b.module)));

  console.log('CORTEX preflight —', report.ts);
  console.log('target:', target);
  console.log('\nModules:');
  for (const m of report.modules) {
    console.log(
      '  -', m.name,
      '| enabled=' + (m.enabled ? 'yes' : 'no'),
      '| script=' + (m.scriptPresent ? 'yes' : 'NO'),
      '| ledger=' + (m.ledgerPresent ? m.lineCount + ' lines' : 'missing'),
      '| last=' + (m.lastProducedOutput || 'never'),
      '| age=' + m.staleness,
      '| episodes=' + m.episodes,
    );
  }
  console.log('\nLocks:');
  if (!report.locks.length) console.log('  (none)');
  for (const l of report.locks) {
    console.log('  -', l.module, 'pid=' + l.pid, 'alive=' + l.pidAlive, 'isLive=' + l.isLive, l.wedged ? 'WEDGED' : 'ok');
  }
  console.log('\nOpportunities (ranked):');
  if (!report.opportunities.length) console.log('  (none)');
  for (const o of report.opportunities) {
    console.log('  [' + o.rank + ']', o.kind, o.module, '—', o.detail);
  }

  ensureMem();
  atomicWriteJson(PREFLIGHT_PATH, report);
  console.log('\nWrote', path.relative(ROOT, PREFLIGHT_PATH));
  return 0;
}

function usage() {
  console.log(`CORTEX — health-gated learning-module supervisor

Usage:
  node scripts/cortex.cjs run [--only=name,...] [--dry]
  node scripts/cortex.cjs preflight [--target DIR]
  node scripts/cortex.cjs --help

Modules (ordered):
${MODULE_REGISTRY.map((m) => '  - ' + m.name + (m.enabled === false ? ' (disabled)' : '') + '  ' + m.cmd.join(' ')).join('\n')}

Env: sets FUSION_ROLE=background for child work.
`);
}

function main() {
  const opts = parseArgs(process.argv);
  const cmd = opts.cmd == null ? '' : String(opts.cmd).trim();
  if (opts.help || !cmd) {
    usage();
    return 0;
  }
  if (cmd === 'run') return runModules(opts);
  if (cmd === 'preflight') return preflight(opts.target);
  console.error('[cortex] unknown command:', JSON.stringify(cmd));
  usage();
  return 1;
}

if (require.main === module) {
  let code = 0;
  try {
    code = main() || 0;
  } catch (e) {
    // fail-open: never throw out of main
    try {
      ensureMem();
      jsonlAppend(ALARMS_PATH, {
        ts: new Date().toISOString(),
        type: 'cortex-main-throw',
        detail: String((e && e.stack) || e),
      });
    } catch (_) {}
    console.error('[cortex] fail-open caught:', (e && e.message) || e);
    code = 1;
  }
  process.exit(code);
}

module.exports = {
  MODULE_REGISTRY,
  jsonlAppend,
  readJsonl,
  safeStat,
  snapshot,
  parseArgs,
  selectedModules,
  loadHealthMap,
  writeModuleHealth,
  preflight,
  runModules,
  main,
};
