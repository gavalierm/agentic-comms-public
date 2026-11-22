// ttl: 2026-12-22
// Audit 2026-11-22 (half states): a step of several writes that stops between them (process killed, write fails) is
// finished by its repeat or by repair() at the next start; no message is lost or doubled, no bell is lost.
// The stop is a throw at the n-th call of one store method: the same on-disk result as a kill at that write.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { Store } from '../src/server/store.mjs';
import { Service } from '../src/server/service.mjs';
import { CommsError } from '../src/client/index.mjs';
import { Waker } from '../src/wake/index.mjs';
import { tryPidLock } from '../src/common/lock.mjs';
import { tmpDir, cleanup, makeInstance, startInstance, makeClient, api, addKey } from './helpers.mjs';

const ctx = { brain: 'b1', brain_name: 'b1', machine: 'm1' };
class Stop extends Error {}

function fresh(t) {
  const dir = tmpDir('comms-half-');
  t.after(() => cleanup(dir));
  const store = new Store(dir);
  store.init({ instance: 'half', sender: 'alice' });
  return { dir, store, svc: new Service(store) };
}
/** A new service on the same folder, as a start does (repair before the first request). */
const restart = (store) => { const s = new Service(store); s.repair(); return s; };
/** Run fn; the n-th call of store[method] throws before it writes. */
function stopAt(store, method, n, fn) {
  const orig = store[method].bind(store);
  let i = 0;
  store[method] = (...a) => { if (++i === n) throw new Stop(); return orig(...a); };
  try { assert.throws(fn, Stop); } finally { store[method] = orig; }
}
const reg = (svc, topic, holder, machine = 'm1') => svc.registerTopic({ project: 'p', topic, subject: 's', holder, holder_machine: machine, machine }, 'alice', ctx);

test('M3: a record file that is not JSON is moved aside and read as absent; a config file still stops with its name', (t) => {
  const { dir, store, svc } = fresh(t);
  reg(svc, 't', 'thr-B');
  const s = svc.send('alice', { project: 'p', topic: 't', level: 'assist', text: 'one', thread_id: 'thr-A' }, ctx);
  for (const d of ['messages', 'events', 'turns', 'threads', 'notices', 'topics']) fs.writeFileSync(path.join(dir, d, 'zero.json'), '');
  assert.equal(restart(store).count({ project: 'p', topic: 't' }, ctx).total, 1, 'the service starts and reads the mailbox');
  assert.equal(store.eventsSince(0).length, 1);
  assert.ok(fs.existsSync(path.join(dir, 'messages', 'zero.json.corrupt')), 'kept next to its place');
  assert.equal(store.message(s.id).text, 'one');
  fs.writeFileSync(path.join(dir, 'keys.json'), '');
  assert.throws(() => store.keys(), /keys\.json/, 'never guessed: the error names the file');
});

test('M4, M7: a send stopped after its first write is finished by its repeat or the next start: one message, one event, one notice', (t) => {
  for (const [method, n, topic] of [['saveEvent', 1, 't'], ['saveMessage', 2, 't'], ['saveNotice', 1, 'nowhere'], ['saveMessage', 2, 'nowhere']]) {
    const { store, svc } = fresh(t);
    reg(svc, 't', 'thr-B');
    const body = { project: 'p', topic, level: 'assist', text: 'once', thread_id: 'thr-A', client_op_id: 'op-1' };
    stopAt(store, method, n, () => svc.send('alice', body, ctx));
    // The repeat of the outbox comes first (the service stayed up), then a start: neither makes a second message.
    const again = svc.send('alice', body, ctx);
    assert.equal(again.replayed, true, `${method} #${n}`);
    const after = restart(store);
    assert.deepEqual(store.messages().map((m) => [m.id, !!m.delivering]), [[again.id, false]]);
    if (topic === 't') assert.equal(store.eventsSince(0).filter((e) => e.message_id === again.id).length, 1, 'the bell rings, once');
    else assert.deepEqual(after.notices().map((x) => [x.kind, x.message_id]), [['unregistered-topic', again.id]], 'a held message has its one notice');
  }
});

test('M11, M12: a resolve stopped between its writes: its repeat is a replay, one reply, one bell, one row for the sender', (t) => {
  // (writes of a resolve with text: the intent on the original, the reply, the event, the original)
  for (const [state, method, n, withRestart] of [['otázka', 'saveMessage', 3, true], ['hotovo', 'saveMessage', 3, false], ['hotovo', 'saveEvent', 1, true]]) {
    const { store, svc } = fresh(t);
    reg(svc, 't', 'thr-B');
    const s = svc.send('alice', { project: 'p', topic: 't', level: 'blocker', text: 'q', thread_id: 'thr-A', thread_machine: 'm1' }, ctx);
    svc.receive({ project: 'p', topic: 't', thread: 'thr-B' }, ctx);
    const body = { id: s.id, state, text: 'answer', project: 'p', topic: 't', thread: 'thr-B', client_op_id: 'op-2' };
    stopAt(store, method, n, () => svc.resolve('alice', body, ctx));
    const again = (withRestart ? restart(store) : svc).resolve('alice', body, ctx);
    const replies = store.messages((m) => m.reply_to === s.id);
    assert.equal(replies.length, 1, `${state} ${method} #${n}: one reply`);
    assert.deepEqual([again.replayed, again.answer_id, store.message(s.id).resolving], [true, replies[0].id, undefined]);
    assert.equal(store.eventsSince(0).filter((e) => e.type === 'reply').length, 1, 'the sender is rung once');
  }
  // Settle (no reply): the sender's row is written before the record, so a stop loses neither.
  const { store, svc } = fresh(t);
  reg(svc, 't', 'thr-B');
  const s = svc.send('alice', { project: 'p', topic: 't', level: 'assist', text: 'do', thread_id: 'thr-A' }, ctx);
  svc.receive({ project: 'p', topic: 't', thread: 'thr-B' }, ctx);
  const body = { id: s.id, state: 'hotovo', project: 'p', topic: 't', thread: 'thr-B', client_op_id: 'op-3' };
  stopAt(store, 'saveMessage', 1, () => svc.resolve('alice', body, ctx));
  assert.equal(store.message(s.id).status, 'picked');
  svc.resolve('alice', body, ctx);
  assert.deepEqual(svc.obligations({ thread: 'thr-A' }, ctx).recent.map((r) => r.line), [`settled ${s.id}`]);
});

test('M8, M19: undelivered and its wait are one write; a cut close and a cut move are finished; an orphan notice is closed', (t) => {
  const { store, svc } = fresh(t);
  reg(svc, 't', 'thr-B');
  const ids = [0, 1, 2].map((i) => svc.send('alice', { project: 'p', topic: 't', level: 'assist', text: `m${i}`, thread_id: 'thr-A' }, ctx).id);
  // Close: the topic record, then one write per message; stopped at the second message.
  stopAt(store, 'saveMessage', 2, () => svc.registerTopic({ project: 'p', topic: 't', close: true, holder: 'thr-B', machine: 'm1' }, 'alice', ctx));
  assert.deepEqual([store.message(ids[0]).status, store.message(ids[0]).wait_reason], ['undelivered', 'undelivered'], 'status and wait in one write');
  const after = restart(store);
  assert.deepEqual(ids.map((id) => store.message(id).status), ['undelivered', 'undelivered', 'undelivered']);
  assert.equal(after.due('wake').due.length, 3, 'every sender is told');

  // Move m1 → m2 cut at the second message; the holder registers again before any restart.
  const b = fresh(t);
  reg(b.svc, 't', 'thr-B', 'm1');
  for (let i = 0; i < 2; i++) b.svc.send('alice', { project: 'p', topic: 't', level: 'assist', text: `m${i}`, thread_id: 'thr-A' }, ctx);
  stopAt(b.store, 'saveMessage', 2, () => reg(b.svc, 't', 'thr-B', 'm2'));
  assert.equal(reg(b.svc, 't', 'thr-B', 'm2').moved.length, 1, 'the registration finishes the move');
  assert.deepEqual(b.store.messages().map((m) => m.to_machine), ['m2', 'm2']);
  assert.deepEqual(b.store.topics().filter((x) => x.state !== 'closed').map((x) => x.machine), ['m2']);

  // A held message bounced, stopped before its notice was closed: decide closes the notice (it was 409 for ever).
  const c = fresh(t);
  const held = c.svc.send('alice', { project: 'p', topic: 'nowhere', level: 'assist', text: 'held', thread_id: 'thr-A' }, ctx);
  stopAt(c.store, 'saveNotice', 1, () => c.svc.bounce({ message_id: held.id, holder: null, reason: 'thread archived' }));
  assert.deepEqual(c.svc.decide({ notice_id: held.notice_id, decision: 'discard' }, ctx), { notice_id: held.notice_id, decision: 'undelivered', closed: true });
  assert.equal(c.svc.notices().length, 0);
});

test('M13: the same close of a turn sent twice keeps the record (no new closed_at: the wake saw a false stall)', (t) => {
  const { svc } = fresh(t);
  const open = svc.turn({ thread: 'thr-A', state: 'open', machine: 'm1' }, ctx).turn;
  const close = { thread: 'thr-A', state: 'closed', machine: 'm1', next: 'step 2', opened_at: open.opened_at };
  const first = svc.turn(close, ctx).turn;
  const second = svc.turn(close, ctx);
  assert.deepEqual([second.repeated, second.turn.closed_at], [true, first.closed_at]);
  assert.equal(svc.turn({ ...close, next: 'step 3' }, ctx).repeated, undefined, 'another next step is a new close');
});

test('M1: a receive whose answer is lost leaves the mail pending; the bodies arrive first, the pickup is confirmed after', async (t) => {
  const inst = makeInstance('half-m1');
  const run = await startInstance(inst);
  t.after(async () => { await run.stop(); cleanup(inst.dir); });
  const a = api(inst);
  await a.register({ project: 'p', topic: 't', holder: 'thr-B', holder_machine: 'm1', machine: 'm1' });
  const steer = await a.send({ project: 'p', topic: 't', machine: 'm1', level: 'steer', text: 'STOP', thread_id: 'thr-A' });
  const c = makeClient(inst, { machine: 'm1' });
  const box = { project: 'p', topic: 't', thread: 'thr-B' };
  const real = c.request.bind(c);
  // The service answers, the answer does not arrive (client timeout on a stalled service).
  const lost = (when) => async (...x) => { const r = await real(...x); if (x[1] === '/receive' && when()) throw new CommsError('UNAVAILABLE', 'answer lost'); return r; };
  c.request = lost(() => true);
  await assert.rejects(c.receive(box), /answer lost/);
  assert.equal((await a.message(steer.id)).status, 'pending', 'a steer ended by the read itself was lost');
  // The confirmation does not reach the service: the caller has the body, the mail stays pending and comes again.
  let n = 0;
  c.request = async (...x) => { if (x[1] === '/receive' && ++n === 2) throw new CommsError('UNAVAILABLE', 'not sent'); return real(...x); };
  assert.deepEqual((await c.receive(box)).messages.map((m) => [m.text, m.pickup]), [['STOP', 'unconfirmed']]);
  c.request = real;
  assert.deepEqual((await c.receive(box)).messages.map((m) => [m.text, m.status, m.pickup]), [['STOP', 'done', undefined]]);
  assert.deepEqual([(await a.message(steer.id)).status, (await a.count(box)).total], ['done', 0]);
});

test('M2, M18, --no-queue: a queued write refused at the flush tells its thread; only the key that queued an item sends it; a send without a queue keeps nothing', async (t) => {
  const inst = makeInstance('half-out');
  let run = await startInstance(inst);
  t.after(async () => { await run.stop(); cleanup(inst.dir); });
  const a = api(inst);
  await a.register({ project: 'p', topic: 'open', holder: 'thr-B', holder_machine: 'm1', machine: 'm1' });
  await a.register({ project: 'p', topic: 'shut', holder: 'thr-B', holder_machine: 'm1', machine: 'm1' });
  await a.register({ project: 'p', topic: 'shut', close: true, holder: 'thr-B', machine: 'm1' });
  const outbox = path.join(inst.dir, 'client', 'outbox');
  const items = () => fs.readdirSync(outbox).filter((f) => f.endsWith('.json'));
  await run.stop();
  const alice = makeClient(inst, { thread: 'thr-A', machine: 'm1' });
  // Without a queue: the caller hears "unavailable" and nothing is kept (it delivers another way).
  await assert.rejects(alice.send({ project: 'p', topic: 'open', level: 'assist', text: 'report' }, { queue: false }), (e) => e.code === 'UNAVAILABLE');
  assert.equal(fs.existsSync(outbox), false);
  assert.equal((await alice.send({ project: 'p', topic: 'open', level: 'assist', text: 'kept' })).queued, true);
  assert.equal((await alice.send({ project: 'p', topic: 'shut', level: 'blocker', text: 'refused later' })).queued, true);
  run = await startInstance(inst);
  // Another key on the same outbox (the wake): it sends none of alice's items, and a refused key moves none away.
  await makeClient(inst, { key: inst.store.addKey('wake').key, brain: null }).flushOutbox();
  assert.deepEqual((await makeClient(inst, { key: 'not-a-key' }).flushOutbox()).sent, []);
  for (const f of items()) { const file = path.join(outbox, f); const it = JSON.parse(fs.readFileSync(file, 'utf8')); delete it.key_id; fs.writeFileSync(file, JSON.stringify(it)); }
  await assert.rejects(makeClient(inst, { key: 'not-a-key' }).flushOutbox(), (e) => e.status === 401, 'an item without an owner (older client): 401 stops the flush');
  assert.deepEqual([items().length, inst.store.messages().length], [2, 0]);
  const f = await makeClient(inst, { thread: 'thr-A', machine: 'm1' }).flushOutbox();
  assert.deepEqual([f.sent.length, f.rejected.map((r) => r.status), inst.store.messages().map((m) => [m.sender, m.text])], [1, [410], [['alice', 'kept']]]);
  const rows = (await a.obligations({ thread: 'thr-A' })).recent;
  assert.deepEqual(rows.map((r) => r.kind), ['rejected'], 'the thread that queued the refused send is told');
  assert.match(rows[0].line, /^queued send to p\/shut of \S+ refused \(410\)/);
  // The service refuses a send that reaches it after its sender gave up (not_after of a send without a queue).
  const late = await a.call('POST', '/send', { project: 'p', topic: 'open', level: 'assist', text: 'late', not_after: new Date(Date.now() - 1000).toISOString() });
  assert.deepEqual([late.status, inst.store.messages().length], [409, 1]);
});

test('M9, M16, M17 (wake): a ring is recorded after it is delivered, a notice after it is made; a failed confirmation does not ring again', async (t) => {
  const inst = makeInstance('half-wake');
  const run = await startInstance(inst);
  t.after(async () => { await run.stop(); cleanup(inst.dir); });
  const a = api(inst);
  const rings = [];
  let ringOk = true;
  const adapter = { name: 'fake', command: ['fake'], ring: async (h, text) => { rings.push(`${h}: ${text}`); return ringOk ? { ok: true } : { ok: false, stderr: 'time limit' }; }, status: async () => ({ ok: true, running: false, archived: false, run: null }) };
  const client = makeClient(inst, { key: addKey(inst, 'wake'), brain: null });
  const realNotice = client.createNotice.bind(client);
  let noticeOk = true;
  client.createNotice = async (b) => { if (!noticeOk) throw new CommsError('UNAVAILABLE', 'comms unavailable'); return realNotice(b); };
  const w = new Waker({ client, adapter, stateFile: path.join(inst.dir, 'client', 'wake', 'wake-state.json'), machine: 'm1', continueDelayMs: 0, continueRetryMs: 0, log: () => {} });
  const acts = (r) => r.map((x) => `${x.action}${x.reason ? `:${x.reason}` : ''}`).join(',');
  const turnEnds = async (thread, next) => { await a.turn({ thread, state: 'open', machine: 'm1' }); await a.turn({ thread, state: 'closed', machine: 'm1', next }); };

  // M17: the continuation ring fails once; the next round rings (it was "done" for good).
  await turnEnds('thr-A', 'step 2');
  ringOk = false;
  assert.equal(acts(await w.continueOnce()), 'failed:ring');
  ringOk = true;
  assert.equal(acts(await w.continueOnce()), 'rang');
  assert.equal(acts(await w.continueOnce()), 'skipped:done');
  // M16: the same step again is a stall; its notice fails once and is made in the next round.
  await turnEnds('thr-A', 'step 2');
  noticeOk = false;
  assert.equal(acts(await w.continueOnce()), 'failed:notice');
  noticeOk = true;
  assert.equal(acts(await w.continueOnce()), 'notified:stalled');
  assert.deepEqual((await a.notices()).map((n) => n.kind), ['turn-stalled']);

  // M9: the due wait is rung once; while the service cannot write the confirmation it is confirmed again, not rung.
  await a.register({ project: 'p', topic: 't', holder: 'thr-B', holder_machine: 'm1', machine: 'm1' });
  const s = await a.send({ project: 'p', topic: 't', machine: 'm1', level: 'blocker', text: 'q', thread_id: 'thr-S', thread_machine: 'm1' });
  await a.waitAdopt({ id: s.id, due_at: new Date(Date.now() - 1000).toISOString() });
  const svc = run.srv.service;
  const realRang = svc.waitRang.bind(svc);
  svc.waitRang = () => { throw new Error('ENOSPC'); };
  rings.length = 0;
  for (let i = 0; i < 3; i++) await w.dueOnce();
  svc.waitRang = realRang;
  assert.equal(acts(await w.dueOnce()), 'confirmed');
  assert.deepEqual([rings, (await a.due()).due.length], [[`thr-S: no reply ${s.id}`], 0]);
});

test('M10: a lock file that cannot be read is held while young; a holder that was replaced learns it at its next beat', (t) => {
  const dir = tmpDir('comms-half-lock-');
  t.after(() => cleanup(dir));
  const file = path.join(dir, 'x.lock');
  const a = tryPidLock(file, { staleMs: 60_000 });
  assert.ok(a.handle);
  fs.truncateSync(file, 0); // what a reader met inside a heartbeat that truncated first
  assert.deepEqual(tryPidLock(file, { staleMs: 60_000, pid: 1 }), { lock: null }, 'not taken from a live holder');
  assert.equal(a.handle.beat(), true);
  assert.equal(JSON.parse(fs.readFileSync(file, 'utf8')).pid, process.pid, 'the holder writes its record again');
  fs.writeFileSync(file, JSON.stringify({ pid: 1, heartbeat_at: new Date().toISOString() }));
  assert.equal(a.handle.beat(), false, 'replaced: the old holder must stop');
});

test('M6: a live holder of the serve lock that does not answer keeps its socket; a replaced service closes without taking the socket path', async (t) => {
  const inst = makeInstance('half-serve');
  t.after(() => cleanup(inst.dir));
  const [lockFile, sock] = [path.join(inst.dir, 'serve.lock'), path.join(inst.dir, 'comms.sock')];
  const other = () => fs.writeFileSync(lockFile, JSON.stringify({ pid: process.ppid, heartbeat_at: new Date().toISOString() }));
  fs.writeFileSync(sock, ''); // the socket of a service that starts or stands still: the probe gets no answer
  other();
  await assert.rejects(startInstance(inst), (e) => e.code === 'ALREADY_RUNNING' && e.pid === process.ppid);
  assert.ok(fs.existsSync(sock), 'not unlinked under the holder');
  fs.rmSync(lockFile); fs.rmSync(sock);
  const run = await startInstance(inst);
  other(); // this service stood still and was replaced
  await run.stop();
  assert.ok(fs.existsSync(sock), 'the path belongs to the new service');
});
