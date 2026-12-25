import fs from 'node:fs';
import path from 'node:path';
import { randomBytes, createHash } from 'node:crypto';

export const LEVELS = ['blocker', 'steer', 'assist'];
/** State a reply carries (workflow P-061): one final `hotovo` per message; `otázka` and `čakám` are interim. */
export const REPLY_STATES = ['hotovo', 'otázka', 'čakám'];
export const FINAL_REPLY_STATE = 'hotovo';
/**
 * Answer states the service writes itself (`answer_origin: code`) to an unpicked steer/assist/blocker past its deadline:
 * `otázka` = the recipient waits for the operator (dialog, or its last turn ended with a question); `busy` = the recipient
 * runs an open turn that holds the message back (discussion with the operator), it is delivered after the turn.
 * `busy` is not a reply state (a reply cannot carry it).
 */
export const CODE_ANSWER_STATES = ['otázka', 'busy'];
/** Level removed (operator 2026-11-02): refused with this text, pointing to the valid levels. */
export const LEVEL_REMOVED_TEXT = 'úroveň „info“ bola zrušená; použi assist (nečakáš, príjemca prečíta pri voľnom bode), steer (príjemca rieši hneď) alebo blocker (čakáš na odpoveď). Platné úrovne: ' + 'blocker|steer|assist';
/** Deadline for PICKUP (the body is read), not for the answer. `ttl` may shorten it, never extend it. A reply has none; it carries a state (REPLY_STATES). */
export const DEFAULT_TTL = { blocker: '5m', steer: '5m', assist: '30m' };
export const MAX_TTL = { blocker: '5m', steer: '5m', assist: '30m' };
/** `pickup` of a message that `receive` showed with `hold`: the pickup is written by the client's confirming read (service receive, client confirmReceive). */
export const PICKUP_UNCONFIRMED = 'unconfirmed';
const NAME_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;

export function isValidName(s) {
  return typeof s === 'string' && NAME_RE.test(s);
}

/** Fields that hold a mail name. Names do not depend on case (operator 2026-12-25); a brain_name is a label, compared so. */
const NAME_FIELDS = new Set(['project', 'topic', 'persona', 'from_project', 'from_topic', 'brain', 'from_brain', 'to_brain', 'topics', 'target']);
/**
 * The same value with every mail name in lower case, at any depth. The one place of the rule: the server folds each
 * request (http.mjs) and the stored records once (migrate.mjs), so every comparison stays exact.
 */
export function foldNames(v) {
  if (Array.isArray(v)) return v.map(foldNames);
  if (!v || typeof v !== 'object') return v;
  return Object.fromEntries(Object.entries(v).map(([k, x]) => [k, typeof x === 'string' ? (NAME_FIELDS.has(k) ? x.toLowerCase() : x) : foldNames(x)]));
}

/** Mailbox of a persona's main thread: reserved project `@<persona>`, topic `main`. */
export const PERSONA_MAIN_TOPIC = 'main';
export function personaProject(persona) {
  return `@${persona}`;
}

/** Machine key: lower case, only [a-z0-9.-]; the same host name gives the same key on every OS. */
export function normalizeMachine(name) {
  if (name == null || name === '') return null;
  const k = String(name).trim().toLowerCase().replace(/[^a-z0-9.-]+/g, '-').replace(/^-+|-+$/g, '');
  return k || null;
}

export function nowIso() {
  return new Date().toISOString();
}

/** Levels the recipient's open discussion with the operator holds back (D-0015, D-0022); a blocker passes. */
export const DISCUSSION_HELD_LEVELS = ['steer', 'assist'];
/**
 * The thread of a turn record discusses with the operator (D-0015): its open turn says so (`discussion`, set by the
 * workflow hook) or waits for the operator's dialog (`waiting_operator`), or its last turn ended with a question to the
 * operator (closed with `discussion`). A record without the field (older workflow) discusses only in the dialog.
 */
export function discussionOpen(turn) {
  if (!turn) return false;
  if (turn.state === 'open') return !!(turn.discussion || turn.waiting_operator);
  return turn.state === 'closed' && !!turn.discussion;
}

/**
 * Deadline of an open turn record when the thread's state cannot be read from T3 (the service never can; wake without
 * `status` or when T3 does not answer): an open record whose last write (open, discussion, waiting_operator) is older
 * says nothing about a running thread (interrupted, archived, Stop lost), so it gives no `busy`.
 */
export const TURN_BUSY_MAX_MS = 60 * 60 * 1000;
/** The open turn record is younger than its deadline (TURN_BUSY_MAX_MS): the only `busy` without the thread's state. */
export function turnFresh(turn, now = Date.now(), maxMs = TURN_BUSY_MAX_MS) {
  if (!turn || turn.state !== 'open') return false;
  const at = [turn.opened_at, turn.discussion_at, turn.waiting_operator_at].map((v) => Date.parse(v || '')).filter(Number.isFinite);
  return at.length > 0 && now - Math.max(...at) < maxMs;
}

/**
 * Time-sortable id: 20261101T001234567Z-00a1b2c3. Ids created in the same
 * millisecond by one process stay in creation order (monotonic counter).
 */
let lastIdTs = '';
let idCounter = 0;
export function newId() {
  const ts = nowIso().replace(/[-:.]/g, '');
  if (ts === lastIdTs) idCounter = (idCounter + 1) % 0x10000; else { lastIdTs = ts; idCounter = 0; }
  return `${ts}-${idCounter.toString(16).padStart(4, '0')}${randomBytes(2).toString('hex')}`;
}

export function textHash(text) {
  return createHash('sha1').update(String(text ?? ''), 'utf8').digest('hex').slice(0, 16);
}

export function newSecret() {
  return randomBytes(24).toString('base64url');
}

export function readJson(file, fallback = undefined) {
  let raw;
  try {
    raw = fs.readFileSync(file, 'utf8');
  } catch (e) {
    if (e.code === 'ENOENT' && fallback !== undefined) return fallback;
    throw e;
  }
  // The error names the file: "Unexpected end of JSON input" alone did not say which file stops the start.
  try { return JSON.parse(raw); } catch (e) { throw Object.assign(new Error(`${file}: ${e.message}`), { code: 'EJSON', file }); }
}

/** Suffix of a record file that could not be parsed (kept next to its place; `listJsonFiles` does not list it). */
export const CORRUPT_SUFFIX = '.corrupt';

/**
 * Read one record of a store (a message, a turn, an outbox item, a cache). A file that is not JSON (zero length after
 * a power cut, a cut write on a file system without atomic rename) is moved aside as `<file>.corrupt` and read as
 * absent: one such file stopped every scan of its folder, so the service, the client and the wake stood for good
 * (audit 2026-11-22). Not for instance.json, keys.json, meta.json or a config: without them nothing may guess.
 * @param {(file: string, error: Error) => void} [onCorrupt]  told once, after the file is moved
 */
export function readRecord(file, fallback = null, onCorrupt = null) {
  try {
    return readJson(file, fallback);
  } catch (e) {
    if (e.code !== 'EJSON') throw e;
    try { fs.renameSync(file, file + CORRUPT_SUFFIX); } catch { /* another reader moved it */ }
    if (onCorrupt) onCorrupt(file, e);
    return fallback;
  }
}

/**
 * Atomic write: temp file in the same dir, then rename. `durable`: the content is on the disk before the rename (fsync),
 * for a file that is the only copy of a write (an outbox item); not for the service's records (an fsync is ~2.6 ms on
 * ext4 against 0.06 ms, in the one process that serves every request).
 */
export function writeJson(file, data, mode = 0o600, { durable = false } = {}) {
  fs.mkdirSync(path.dirname(file), { recursive: true, mode: 0o700 });
  const tmp = `${file}.${process.pid}.${randomBytes(2).toString('hex')}.tmp`;
  const text = JSON.stringify(data, null, 2) + '\n';
  if (durable) {
    const fd = fs.openSync(tmp, 'w', mode);
    try { fs.writeSync(fd, text); fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
  } else fs.writeFileSync(tmp, text, { mode });
  fs.renameSync(tmp, file);
}

export function listJsonFiles(dir) {
  try {
    return fs.readdirSync(dir).filter((f) => f.endsWith('.json')).sort();
  } catch (e) {
    if (e.code === 'ENOENT') return [];
    throw e;
  }
}

export function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

/** Human readable waiting time for the operator page (Slovak). */
export function waitingText(sinceIso, now = Date.now()) {
  const s = Math.max(0, Math.round((now - Date.parse(sinceIso)) / 1000));
  if (s < 60) return `${s} s`;
  const m = Math.round(s / 60);
  if (m < 60) return `${m} min`;
  const h = Math.round(m / 60);
  if (h < 48) return `${h} h`;
  return `${Math.round(h / 24)} d`;
}

export class HttpError extends Error {
  constructor(status, message, extra = {}) {
    super(message);
    this.status = status;
    this.extra = extra;
  }
}

/**
 * Duration to whole seconds: `90s`, `30m`, `4h`, `1d` or a plain number of seconds.
 * `0` = no limit. Returns null for an invalid value.
 */
export function parseDuration(v) {
  if (typeof v === 'number') return Number.isFinite(v) && v >= 0 ? Math.round(v) : null;
  const m = /^\s*(\d+(?:\.\d+)?)\s*([smhd]?)\s*$/i.exec(String(v ?? ''));
  if (!m) return null;
  const mult = { '': 1, s: 1, m: 60, h: 3600, d: 86400 }[m[2].toLowerCase()];
  return Math.round(Number(m[1]) * mult);
}

/**
 * Point in time from a command output: ISO 8601, epoch seconds or milliseconds
 * (also `@<epoch>` of `systemctl --timestamp=unix`), or the systemd format
 * `Sun 2026-11-01 16:32:21 UTC`. Returns epoch ms or null.
 */
export function parseTimestamp(s) {
  const t = String(s ?? '').trim().split('\n')[0].trim().replace(/^@/, '');
  if (!t || t === 'n/a') return null;
  if (/^\d+(\.\d+)?$/.test(t)) { const n = Number(t); return n > 1e12 ? Math.round(n) : Math.round(n * 1000); }
  let ms = Date.parse(t);
  if (Number.isNaN(ms)) ms = Date.parse(t.replace(/^[A-Za-z]{3}\s+/, ''));
  return Number.isNaN(ms) ? null : ms;
}

/** Thread id as harnesses give it (e.g. T3 `mcp:<uuid>`): letters, digits and `. _ - :`, at most 200 chars. */
export function isValidThread(v) {
  return typeof v === 'string' && v.length <= 200 && /^[A-Za-z0-9._:-]+$/.test(v);
}
