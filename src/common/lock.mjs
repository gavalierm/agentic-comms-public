// Lock files of one machine, shared by the wake lock (src/wake/lock.mjs: one `wake run` per instance) and the flush lock
// of the outbox (src/client/index.mjs: one flush at a time). A lock is a JSON file made with an exclusive create; it
// holds the pid of its holder and a heartbeat time. A holder whose pid is dead or whose heartbeat is stale is replaced.
import fs from 'node:fs';
import { randomBytes } from 'node:crypto';
import { sleep } from './util.mjs';

const TOKEN_LOCK_POLL_MS = 25;

export function readLock(file) {
  try { return JSON.parse(fs.readFileSync(file, 'utf8')); } catch { return null; }
}

export function alive(pid) {
  try { process.kill(pid, 0); return true; } catch (e) { return e.code === 'EPERM'; }
}

/** The holder of the lock record lives: its pid runs and its heartbeat is younger than `staleMs`. */
export function lockLive(lock, staleMs, now = Date.now()) {
  if (!lock || !Number.isInteger(lock.pid)) return false;
  const beat = Date.parse(lock.heartbeat_at || '');
  return alive(lock.pid) && !Number.isNaN(beat) && now - beat < staleMs;
}

/** Exclusive create (`wx`): false when the file is already there. */
export function createExclusive(file, rec) {
  try {
    fs.writeFileSync(file, JSON.stringify(rec), { flag: 'wx' });
    return true;
  } catch (e) {
    if (e.code === 'EEXIST') return false;
    throw e;
  }
}

/**
 * A lock file that cannot be read (between its exclusive create and its write) counts as held while it is young. Read
 * as "no lock", it was taken from a holder that lived (audit 2026-11-22: wake.lock).
 */
export function unreadableLockYoung(file, staleMs) {
  try { return Date.now() - fs.statSync(file).mtimeMs < staleMs; } catch { return false; }
}

/** A token lock is held: its record lives by the holder's own stale time; an unreadable file while it is young. */
function tokenLockLive(file, lock, staleMs) {
  if (lock) return lockLive(lock, lock.stale_ms > 0 ? lock.stale_ms : staleMs);
  return unreadableLockYoung(file, staleMs);
}

/**
 * Remove the lock only when it is still the record `same` accepts (the stale one the caller read). The file is moved
 * aside first (a rename gives each file to one process), then read: a read followed by a remove would delete the lock
 * that another process made in between. Another record is put back (link: never over a newer lock).
 */
export function removeLockIf(file, same) {
  const aside = `${file}.${randomBytes(4).toString('hex')}`;
  try { fs.renameSync(file, aside); } catch { return; }
  if (!same(readLock(aside))) {
    try { fs.linkSync(aside, file); } catch { /* a newer lock is there */ }
  }
  fs.rmSync(aside, { force: true });
}

const removeIfToken = (file, token) => removeLockIf(file, (lock) => lock?.token === token);

/**
 * Rewrite a lock record in place when `mine(record)` holds; false when it does not (the lock is another holder's, or
 * gone). Check and write go through one descriptor, so they touch the same file, never a lock that replaced it; the
 * text is written over the old one and then cut to its length, so a reader never finds the file empty (a rewrite that
 * truncated first did, and the reader took the lock of a live holder).
 */
export function rewriteLock(file, mine, rec) {
  let fd;
  try {
    fd = fs.openSync(file, 'r+');
    let cur = null;
    try { cur = JSON.parse(fs.readFileSync(fd, 'utf8')); } catch { /* unreadable: `mine` decides */ }
    if (!mine(cur)) return false;
    const text = JSON.stringify(rec);
    fs.writeSync(fd, text, 0);
    fs.ftruncateSync(fd, Buffer.byteLength(text));
    return true;
  } catch {
    return false;
  } finally {
    if (fd !== undefined) fs.closeSync(fd);
  }
}

/**
 * The lock of one long-running process per file (`wake run`, `serve`): { pid, started_at, heartbeat_at }. One attempt:
 * `{ handle }` when taken (a stale record is replaced: dead pid, or no heartbeat for `staleMs`), else `{ lock }`, the
 * live holder's record (null while its file is still unreadable and young).
 * handle.beat(): refresh the heartbeat; false when the lock is another process's now (this one stood still longer than
 * `staleMs` and was replaced): the holder must stop, two of them would run. An unreadable file of our own is rewritten.
 * handle.release(): remove our record.
 */
export function tryPidLock(file, { staleMs, pid = process.pid } = {}) {
  const startedAt = new Date().toISOString();
  const rec = () => ({ pid, started_at: startedAt, heartbeat_at: new Date().toISOString() });
  if (!createExclusive(file, rec())) {
    const lock = readLock(file);
    const held = lock ? lock.pid !== pid && lockLive(lock, staleMs) : unreadableLockYoung(file, staleMs);
    if (held) return { lock };
    // Stale, unreadable for too long, or our own from an earlier run of this pid: replace exactly that record.
    removeLockIf(file, (cur) => JSON.stringify(cur) === JSON.stringify(lock));
    if (!createExclusive(file, rec())) return { lock: readLock(file) };
  }
  return {
    handle: {
      beat() {
        const cur = readLock(file);
        if (cur && cur.pid !== pid) return false;
        // Ours, unreadable or gone (removed by hand): written again. A record made by another process in between is
        // not touched (rewriteLock checks it on the descriptor, the create is exclusive); the next beat sees it.
        if (!rewriteLock(file, (c) => !c || c.pid === pid, rec())) { try { createExclusive(file, rec()); } catch { /* next beat */ } }
        return true;
      },
      release: () => removeLockIf(file, (cur) => cur?.pid === pid),
    },
  };
}

/**
 * Lock of a short critical section, owned by a per-acquisition token and not by the pid: two holders in one process
 * exclude each other too. Waits (short polls) at most `waitMs` while a live holder has it; a dead or stale holder is
 * replaced. The record is { pid, token, heartbeat_at, stale_ms }: `stale_ms` is the holder's own bound, so a waiter with
 * a shorter timeout does not replace a holder that is still inside one step.
 * @returns {Promise<{ beat(): boolean, release(): void } | null>} null when the wait ran out
 */
export async function acquireTokenLock(file, { waitMs, staleMs, pollMs = TOKEN_LOCK_POLL_MS }) {
  const token = randomBytes(8).toString('hex');
  const rec = () => ({ pid: process.pid, token, heartbeat_at: new Date().toISOString(), stale_ms: staleMs });
  const until = Date.now() + waitMs;
  for (;;) {
    if (createExclusive(file, rec())) break;
    const lock = readLock(file);
    if (!tokenLockLive(file, lock, staleMs)) {
      removeIfToken(file, lock?.token);
      if (createExclusive(file, rec())) break;
    }
    // Every turn without the lock ends here, so a lock that cannot be removed never spins.
    if (Date.now() >= until) return null;
    await sleep(pollMs);
  }
  return {
    /** Refresh the heartbeat; false when the lock is no longer ours (replaced as stale): the holder must stop. */
    beat() {
      return rewriteLock(file, (cur) => cur?.token === token, rec());
    },
    release() {
      if (readLock(file)?.token === token) removeIfToken(file, token);
    },
  };
}
