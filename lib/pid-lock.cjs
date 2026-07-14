'use strict';
/**
 * pid-lock — single-flight lock that is BOTH age-bounded AND pid-alive-checked.
 *
 * The bug this closes: an age-ONLY lock left behind by a crashed process (a
 * dead-PID corpse) blocks every subsequent run for the entire staleness
 * window — a supervised loop can "exit 0" nightly while doing zero work.
 * Liveness is the missing signal: if the holder's PID no longer exists, the
 * lock is reclaimable IMMEDIATELY, regardless of age. Age only bounds a
 * still-alive (possibly hung) holder or a clock-skewed timestamp.
 */
const fs = require('fs');
const path = require('path');

const DEFAULT_MAX_MS = 4 * 60 * 60 * 1000; // 4h

function normalizePid(pid) {
  const n = Number(pid);
  return Number.isInteger(n) && n > 0 ? n : null;
}

function resolveMaxMs(maxMs) {
  const n = Number(maxMs);
  return Number.isFinite(n) && n > 0 ? n : DEFAULT_MAX_MS;
}

/** true if pid exists (EPERM = exists, other owner); false on ESRCH/invalid. */
function pidAlive(pid) {
  const n = normalizePid(pid);
  if (n == null) return false;
  try {
    process.kill(n, 0);
    return true;
  } catch (err) {
    return !!(err && err.code === 'EPERM');
  }
}

/** Parse JSON {pid,ts} from lockPath; null if missing/unparsable/malformed. */
function readLock(lockPath) {
  try {
    const obj = JSON.parse(fs.readFileSync(lockPath, 'utf8'));
    if (!obj || typeof obj !== 'object' || Array.isArray(obj)) return null;
    if (obj.ts == null || (typeof obj.ts !== 'string' && typeof obj.ts !== 'number')) return null;
    return { pid: obj.pid, ts: obj.ts };
  } catch {
    return null;
  }
}

/**
 * A lock is live only if its pid is alive AND its age < maxMs.
 * Dead pid => NOT live (reclaimable now, regardless of age).
 * No pid recorded => fall back to age-only.
 * Math.abs(age) tolerates clock skew (a future ts still expires).
 */
function isLive(lock, maxMs) {
  if (!lock || lock.ts == null) return false;
  const t = typeof lock.ts === 'number' ? lock.ts : Date.parse(String(lock.ts));
  if (Number.isNaN(t)) return false;
  const ageOk = Math.abs(Date.now() - t) < resolveMaxMs(maxMs);
  if (normalizePid(lock.pid) == null) return ageOk; // legacy age-only lock
  if (!pidAlive(lock.pid)) return false;
  return ageOk;
}

function ownedByUs(lock) {
  return normalizePid(lock && lock.pid) === process.pid;
}

function payload() {
  return JSON.stringify({ pid: process.pid, ts: new Date().toISOString() });
}

/**
 * Try to become the lock owner. Atomic create via 'wx'; on EEXIST, reclaim
 * only if the existing lock is NOT live: unlink then re-'wx' — the exclusive
 * create closes the TOCTOU window (two reclaimers can both unlink, but only
 * one 'wx' can succeed). Fail-open: any unexpected error => false (not owner).
 */
function acquire(lockPath, opts) {
  const maxMs = resolveMaxMs(opts && opts.maxMs);
  try {
    fs.mkdirSync(path.dirname(lockPath), { recursive: true });
    try {
      fs.writeFileSync(lockPath, payload(), { flag: 'wx' });
      return true;
    } catch (err) {
      if (!err || err.code !== 'EEXIST') return false;
    }
    if (isLive(readLock(lockPath), maxMs)) return false;
    try {
      fs.unlinkSync(lockPath);
    } catch (err) {
      if (!err || err.code !== 'ENOENT') return false; // ENOENT: another reclaimer beat us to unlink
    }
    fs.writeFileSync(lockPath, payload(), { flag: 'wx' }); // loser gets EEXIST here
    return true;
  } catch {
    return false;
  }
}

/** Heartbeat: only the current owner (lock.pid === process.pid) rewrites ts. */
function refresh(lockPath) {
  try {
    if (!ownedByUs(readLock(lockPath))) return false;
    fs.writeFileSync(lockPath, payload());
    return true;
  } catch {
    return false;
  }
}

/** Only the owner unlinks. Already-gone counts as released. */
function release(lockPath) {
  try {
    if (!ownedByUs(readLock(lockPath))) return false;
    fs.unlinkSync(lockPath);
    return true;
  } catch (err) {
    return !!(err && err.code === 'ENOENT');
  }
}

module.exports = { pidAlive, readLock, isLive, acquire, refresh, release };
