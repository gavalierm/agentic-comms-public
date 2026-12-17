// One `wake run` per instance (issue comms-public#1): Windows Task Scheduler stops only the top process of a task, so a
// restart of the task left the old `node wake.mjs run` running next to the new one (double bells, races on
// wake-state.json). The lock file <state dir>/wake.lock holds { pid, started_at, heartbeat_at }; the holder refreshes the
// heartbeat, a second process waits until the lock is released or goes stale (dead pid or no heartbeat), then takes it.
// The heartbeat also tells `wake status` whether the wake is running.
import fs from 'node:fs';
import path from 'node:path';
import { readLock, lockLive, tryPidLock } from '../common/lock.mjs';

export const LOCK_HEARTBEAT_MS = 30_000;
export const LOCK_STALE_MS = 3 * LOCK_HEARTBEAT_MS;
const LOCK_POLL_MS = 10_000;

export const lockFile = (stateDir) => path.join(stateDir, 'wake.lock');

export const readWakeLock = (stateDir) => readLock(lockFile(stateDir));

/** The lock is held by another live process with a fresh heartbeat (the own pid does not hold it: one `wake run` per process). */
export function lockHeld(lock, { now = Date.now(), pid = process.pid } = {}) {
  return !!lock && lock.pid !== pid && lockLive(lock, LOCK_STALE_MS, now);
}

/**
 * Waits for the lock, then holds it until release(). Resolves null when the signal aborts first.
 * `onLost`: the lock is another process's now (this one stood still past the stale time and was replaced): the caller
 * must stop, else two wake modules ring on one instance.
 * @returns {Promise<{ release(): void } | null>}
 */
export async function acquireWakeLock(stateDir, { log = () => {}, signal = null, pollMs = LOCK_POLL_MS, heartbeatMs = LOCK_HEARTBEAT_MS, onLost = () => {} } = {}) {
  fs.mkdirSync(stateDir, { recursive: true });
  const file = lockFile(stateDir);
  let told = false;
  let handle = null;
  for (;;) {
    if (signal?.aborted) return null;
    const got = tryPidLock(file, { staleMs: LOCK_STALE_MS });
    if (got.handle) { handle = got.handle; break; }
    if (!told) { log(`budenie tejto inštancie už beží (pid ${got.lock ? got.lock.pid : '?'}); čakám, kým skončí`); told = true; }
    await new Promise((r) => {
      const t = setTimeout(r, pollMs);
      signal?.addEventListener('abort', () => { clearTimeout(t); r(); }, { once: true });
    });
  }
  if (told) log('zámok budenia prevzatý');
  const beat = setInterval(() => {
    if (handle.beat()) return;
    clearInterval(beat);
    log('zámok budenia drží iný proces; končím');
    onLost();
  }, heartbeatMs);
  beat.unref?.();
  return {
    release() {
      clearInterval(beat);
      handle.release();
    },
  };
}

/**
 * Wake of this state dir for other callers (client `count`, comms-public#4): null when wake never ran here
 * (no wake-state.json), else { running, pid, heartbeat_at }. The lock file is removed on a clean stop, so a missing
 * lock next to an existing state file means "stopped". `error`: it runs but can ring nobody (Waker.adapterMissing).
 */
export function wakeStatus(stateDir) {
  if (!stateDir || !fs.existsSync(path.join(stateDir, 'wake-state.json'))) return null;
  const lock = readWakeLock(stateDir);
  const running = lockHeld(lock, { pid: -1 });
  let error = null;
  if (running) try { error = JSON.parse(fs.readFileSync(path.join(stateDir, 'wake-state.json'), 'utf8')).adapter_missing || null; } catch { /* being replaced: the next call reads it */ }
  return { running, pid: running ? lock.pid : null, heartbeat_at: running ? lock.heartbeat_at : null, ...(error ? { error } : {}) };
}
