// Start the mail service of one instance on its local socket / named pipe and
// optionally on TCP (bearer key required; HTTPS is left to a reverse proxy).
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { Store } from './store.mjs';
import { Service } from './service.mjs';
import { createHandler } from './http.mjs';
import { migrateData, foldStoredNames } from './migrate.mjs';
import { socketPath } from '../common/paths.mjs';
import { nowIso } from '../common/util.mjs';
import { tryPidLock } from '../common/lock.mjs';

/** Three missed heartbeats of the 30 s tick: a service that stood still for so long may be replaced. */
export const SERVE_LOCK_STALE_MS = 90_000;

/** The lock of the one `serve` of an instance: <data>/serve.lock, { pid, started_at, heartbeat_at }. */
export function serveLockFile(dataDir) {
  return path.join(dataDir, 'serve.lock');
}

/** Probe whether a service answers on the socket. Resolves health JSON or null. */
export function probe(sock, timeout = 500) {
  return new Promise((resolve) => {
    const req = http.request({ socketPath: sock, path: '/health', method: 'GET', timeout }, (res) => {
      let raw = '';
      res.on('data', (d) => { raw += d; });
      res.on('end', () => { try { resolve(JSON.parse(raw)); } catch { resolve(null); } });
    });
    req.on('timeout', () => { req.destroy(); resolve(null); });
    req.on('error', () => resolve(null));
    req.end();
  });
}

/**
 * Start the service. Returns { close(), socket, tcp, service } or throws
 * { code: 'ALREADY_RUNNING', health } if another process serves this instance (`health` null and `pid` set when that
 * process holds the lock but does not answer: it starts, or it stands still).
 * `onLost`: this process stood still longer than SERVE_LOCK_STALE_MS and another `serve` replaced it; it must end.
 */
/** Started by a service manager (systemd: parent PID 1 and INVOCATION_ID; or COMMS_MANAGED=1). A server spawned by a
 * client inherits INVOCATION_ID from its caller but not parent PID 1, so it does not count. */
export function isManagedStart(env = process.env, ppid = process.ppid) {
  return env.COMMS_MANAGED === '1' || (Boolean(env.INVOCATION_ID) && ppid === 1);
}

export async function startServer({ dataDir, tcp = null, log = () => {}, managed = isManagedStart(), onLost = null }) {
  const store = new Store(dataDir);
  if (!store.exists()) throw new Error(`inštancia v ${dataDir} neexistuje; spusťte najprv „comms init“`);
  const sock = socketPath(dataDir);

  const alreadyRunning = (health, pid) => Object.assign(new Error('služba už beží'), { code: 'ALREADY_RUNNING', health, pid });
  const running = await probe(sock);
  if (running && running.ok) throw alreadyRunning(running, running.pid);
  // One serve per instance, by a lock and not by the probe alone: a service that did not answer the 500 ms probe (it
  // still started, or the machine stood still) lost its socket to a second serve, and both ran on one data folder.
  // The lock comes before the socket, the migration and the repair: these have one writer.
  const taken = tryPidLock(serveLockFile(dataDir), { staleMs: SERVE_LOCK_STALE_MS });
  if (!taken.handle) throw alreadyRunning(null, taken.lock?.pid ?? null);
  const lock = taken.handle;
  try {
    return await startLocked({ store, sock, lock, tcp, log, managed, onLost });
  } catch (e) {
    lock.release();
    throw e;
  }
}

async function startLocked({ store, sock, lock, tcp, log, managed, onLost }) {
  if (process.platform !== 'win32') {
    try { fs.unlinkSync(sock); } catch { /* no stale socket */ }
  }

  // 0.4.x data (no meta.json, design 4b) and schema 2 (model 2, topics without brain) are migrated before any request is
  // served, each step with its own backup; a failed verification throws MigrationError and the service does not start.
  const migration = migrateData(store, { log });
  if (migration.migrated) log(`migrated (${migration.steps.join(', ')}) to schema 3, backup ${migration.backup}`);
  foldStoredNames(store, { log });

  store.log = log;
  const service = new Service(store, { log });
  // I5: a reply written without its original (stop between the two writes) is finished before the first request.
  const repaired = service.repair();
  if (repaired.length) log(`repair: ${repaired.length} message(s) finished: ${repaired.join(', ')}`);
  const handler = createHandler(service, store);
  const server = http.createServer(handler);
  server.keepAliveTimeout = 5000;

  await new Promise((resolve, reject) => {
    server.once('error', (e) => {
      if (e.code === 'EADDRINUSE') { e.code = 'ALREADY_RUNNING'; }
      reject(e);
    });
    server.listen(sock, resolve);
  });
  if (process.platform !== 'win32') {
    try { fs.chmodSync(sock, 0o600); } catch { /* best effort */ }
  }

  let tcpServer = null;
  const inst = store.instance();
  // A managed instance is never started by clients: a client autostart in the restart gap would hold the socket
  // and the managed unit would loop on already_running (myserver 2026-11-01).
  if (managed && !inst.managed) { inst.managed = true; store.saveInstance(inst); log('instance marked managed: clients will not autostart it'); }
  let tcpCfg = tcp || inst.tcp || null;
  if (tcpCfg && typeof tcpCfg.port === 'number') {
    tcpServer = http.createServer(handler);
    await new Promise((resolve, reject) => {
      tcpServer.once('error', (e) => { server.close(); reject(e); });
      tcpServer.listen(tcpCfg.port, tcpCfg.host || '127.0.0.1', resolve);
    });
    tcpCfg = { host: tcpCfg.host || '127.0.0.1', port: tcpServer.address().port };
    log(`tcp listening on ${tcpCfg.host}:${tcpCfg.port}`);
  }

  // The heartbeat of the lock rides on the 30 s tick of the service (no timer of its own). A lost lock means another
  // serve owns the socket path now: this one stops and leaves the path alone (see close).
  let lost = false;
  service.onTick = () => {
    if (lost || lock.beat()) return;
    lost = true;
    log('serve lock is held by another process; this service stops and leaves the socket to it');
    onLost?.();
  };
  service.startTimers();
  store.saveServerInfo({ pid: process.pid, instance_id: service.instanceId, socket: sock, tcp: tcpCfg, started_at: nowIso() });
  log(`listening on ${sock} (instance ${inst.instance}, id ${service.instanceId})`);

  let closed = false;
  const close = () => new Promise((resolve) => {
    if (closed) return resolve();
    closed = true;
    service.stopTimers();
    const info = store.serverInfo();
    if (info && info.pid === process.pid) store.clearServerInfo();
    let n = tcpServer ? 2 : 1;
    const done = () => { if (--n === 0) { lock.release(); resolve(); } };
    // Closing a listener unlinks its socket path. After a lost lock the path is the new service's: a replaced service
    // that closed took the socket of the running one with it, and clients met ENOENT. It keeps its listener and ends.
    if (!lost && lock.beat()) server.close(done);
    else { server.unref(); done(); }
    server.closeAllConnections?.();
    if (tcpServer) { tcpServer.close(done); tcpServer.closeAllConnections?.(); }
  });

  return { close, socket: sock, tcp: tcpCfg, service, store, migration, repaired };
}
