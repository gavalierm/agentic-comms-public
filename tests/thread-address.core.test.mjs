// keep: core
// Thread address (operator 2026-11-18, docs/MODEL.md section 4): the maintainer's thread sends a new message to a thread by
// its id (to_thread); the server takes the machine from what it knows of that thread so wake rings it there; any other
// sender is refused (403), an unknown thread is refused (404), and the recipient's answer goes back to the maintainer.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { makeInstance, startInstance, api, cleanup, runCli } from './helpers.mjs';

const MT = 'thread-maintainer';
const R = 'thread-remote';

test('to_thread: only the maintainer thread sends it; rung on the thread\'s machine; unknown thread 404; the answer reaches the maintainer', async () => {
  const inst = makeInstance('thr');
  const { stop } = await startInstance(inst);
  const a = api(inst);
  const messages = () => fs.readdirSync(path.join(inst.dir, 'messages')).filter((f) => f.endsWith('.json')).length;
  try {
    const f = path.join(inst.dir, 'instance.json');
    fs.writeFileSync(f, JSON.stringify({ ...JSON.parse(fs.readFileSync(f, 'utf8')), maintainer: { thread: MT, machine: 'myserver' } }));
    // Unknown thread: nothing to ring, nothing stored.
    await assert.rejects(a.send({ to_thread: R, level: 'assist', text: 'x', thread_id: MT, thread_machine: 'myserver' }), (e) => e.status === 404);
    assert.equal(messages(), 0);
    // The remote thread wrote the maintainer once from its machine: the server knows where it runs.
    const m0 = await a.send({ maintainer: true, level: 'assist', text: 'test', thread_id: R, thread_machine: 'doma-pc' });
    assert.deepEqual([m0.status, m0.to_thread], ['pending', MT]);
    const e0 = (await a.events(0)).find((e) => e.message_id === m0.id);
    assert.deepEqual([e0.holder, e0.holder_machine], [MT, 'myserver'], 'rung on the machine of the maintainer thread');
    const before = messages();
    await assert.rejects(a.send({ to_thread: R, level: 'assist', text: 'x', thread_id: 'thread-other', thread_machine: 'myserver' }), (e) => e.status === 403);
    await assert.rejects(a.send({ to_thread: R, level: 'assist', text: 'x', thread_id: MT, thread_machine: 'elsewhere' }), (e) => e.status === 403, 'the maintainer thread id from another machine');
    await assert.rejects(a.send({ to_thread: R, project: 'p', topic: 't', level: 'assist', text: 'x', thread_id: MT, thread_machine: 'myserver' }), (e) => e.status === 400);
    assert.equal(messages(), before, 'refused sends store nothing');
    const r = await a.send({ to_thread: R, level: 'assist', text: 'ping from the maintainer', thread_id: MT, thread_machine: 'myserver' });
    assert.equal(r.status, 'pending');
    assert.equal(r.to_thread, R);
    // The CLI takes --to-thread (2026-11-18: the option was missing from the client's list, refused as unknown).
    const cli = await runCli(['send', '--data-dir', inst.dir, '--key', inst.key, '--no-start', '--thread', MT, '--machine', 'myserver', '--to-thread', R, '--level', 'assist', '--text', 'cli ping']);
    assert.equal(cli.code, 0, cli.err || cli.out);
    assert.equal(cli.json.to_thread, R);
    const ev = (await a.events(0)).find((e) => e.message_id === r.id);
    assert.equal(ev.holder, R);
    assert.equal(ev.holder_machine, 'doma-pc');
    const got = await a.receive({ thread: R });
    assert.ok(got.some((m) => m.id === r.id && /ping from the maintainer/.test(m.text)));
    await a.resolve({ id: r.id, state: 'hotovo', text: 'pong', thread: R, thread_id: R });
    const back = await a.receive({ thread: MT });
    assert.ok(back.some((m) => m.reply_to === r.id && /pong/.test(m.text)), JSON.stringify(back.map((m) => [m.id, m.reply_to])));
    assert.ok(back.some((m) => m.id === m0.id && /test/.test(m.text)), 'the maintainer reads its mail without a restart');
    // Operator stamp (operator 2026-12-09): the text an operator approved in a dialog travels with its stamp; only the
    // server tells whether the stamping thread is the maintainer's (the recipient trusts it in any brain then).
    const stamp = { by: 'myserver', at: '2026-12-09T09:00:00.000Z', question: 'Poslať?', answer: 'Áno, pošli' };
    await assert.rejects(a.send({ to_thread: R, level: 'steer', text: 'x', thread_id: MT, thread_machine: 'myserver', stamp: { by: 'x' } }), (e) => e.status === 400, 'a stamp without the dialog');
    const s1 = await a.send({ to_thread: R, level: 'assist', text: 'urob to', thread_id: MT, thread_machine: 'myserver', stamp });
    const s2 = await a.send({ maintainer: true, level: 'assist', text: 'iné vlákno', thread_id: R, thread_machine: 'doma-pc', stamp });
    assert.equal((await a.events(0)).find((e) => e.message_id === s1.id).stamped, true);
    assert.ok((await a.count({ thread: R })).items.some((it) => it.id === s1.id && it.stamp?.maintainer === true));
    assert.equal((await a.obligations({ thread: R })).inbox.ids.find((it) => it.id === s1.id).stamp.maintainer, true, 'the mail line of the flow reads the inbox');
    const got1 = (await a.receive({ thread: R })).find((m) => m.id === s1.id);
    assert.deepEqual(got1.stamp, { ...stamp, maintainer: true });
    assert.equal((await a.receive({ thread: MT })).find((m) => m.id === s2.id).stamp.maintainer, false, 'another thread stamps as no maintainer');
    // A stamped reply, and the CLI's --stamp.
    await a.resolve({ id: s1.id, state: 'hotovo', text: 'hotovo', thread: R, thread_id: R, stamp });
    assert.equal((await a.receive({ thread: MT })).find((m) => m.reply_to === s1.id).stamp.answer, 'Áno, pošli');
    const cs = await runCli(['send', '--data-dir', inst.dir, '--key', inst.key, '--no-start', '--thread', MT, '--machine', 'myserver', '--to-thread', R, '--level', 'assist', '--text', 'cli', '--stamp', JSON.stringify(stamp)]);
    assert.equal(cs.code, 0, cs.err || cs.out);
    assert.equal((await a.receive({ thread: R })).find((m) => m.id === cs.json.id).stamp.maintainer, true);
  } finally { await stop(); cleanup(inst.dir); }
});
