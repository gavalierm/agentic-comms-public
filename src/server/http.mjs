// HTTP routing and authentication. Every route except /health requires a key
// (Authorization: Bearer, ?key=, or cookie comms_key). The sender is always
// derived from the key, never from the request body (P-041, P-047).
// Every API request carries X-Comms-Model: 3 (mail model 3); another or no value is 426 (I10).
// Model 3: X-Comms-Brain, X-Comms-Brain-Name and X-Comms-Machine name the caller's brain and machine (the request context);
// a mailbox query's `brain` and `machine` parameters override them.
import { HttpError, normalizeMachine, foldNames } from '../common/util.mjs';
import { renderPage, renderError } from './page.mjs';
import { MAIL_MODEL, MODEL_MISMATCH_TEXT } from './lifecycle.mjs';

const MAX_BODY = 256 * 1024;

export function createHandler(service, store) {
  return async function handle(req, res) {
    const url = new URL(req.url, 'http://comms.local');
    let body = null;
    let sender = null;
    try {
      if (url.pathname === '/health' && req.method === 'GET') return sendJson(res, 200, service.health());

      // Body is read before authentication so that HTML forms may carry the key.
      body = req.method === 'POST' ? foldNames(await readBody(req)) : null;
      // The operator's page (GET / and its form posts) is not an API client; everything else is refused before anything is
      // written (also the client record) when it speaks another model.
      const isPage = (url.pathname === '/' && req.method === 'GET') || (body && body.__form === true);
      if (!isPage && String(req.headers['x-comms-model'] || '') !== String(MAIL_MODEL)) {
        throw new HttpError(426, MODEL_MISMATCH_TEXT, { model: MAIL_MODEL, got: req.headers['x-comms-model'] || null });
      }
      const key = findKey(req, url) || (body && body.__form === true && body.key) || null;
      sender = store.senderForKey(key);
      if (!sender) {
        if (url.pathname === '/' && req.method === 'GET') {
          return sendHtml(res, 401, renderError(401, 'Chýba alebo je neplatný kľúč. Otvorte stránku s parametrom ?key=<kľúč>.'));
        }
        throw new HttpError(401, 'chýba alebo neplatný kľúč');
      }

      service.noteClient(sender, req.headers);
      const ctx = ctxOf(req);
      const route = `${req.method} ${url.pathname}`;
      switch (route) {
        case 'GET /': {
          if (url.searchParams.get('key')) {
            res.setHeader('Set-Cookie', `comms_key=${encodeURIComponent(key)}; HttpOnly; SameSite=Strict; Path=/`);
          }
          const showAll = url.searchParams.get('all') === '1';
          const notices = service.notices({ all: showAll });
          const pending = store.messages((m) => m.status === 'pending').sort((a, b) => a.created_at.localeCompare(b.created_at));
          return sendHtml(res, 200, renderPage({ instance: service.instance, notices, pending, key: url.searchParams.get('key'), showAll }));
        }
        case 'POST /send':
          return sendJson(res, 200, service.send(sender, body, ctx));
        case 'GET /receive': {
          const id = url.searchParams.get('id');
          if (id) return sendJson(res, 200, { messages: [service.receiveOne(id, queryOf(url), sender, ctx)] });
          return sendJson(res, 200, { messages: service.receive(queryOf(url), ctx) });
        }
        case 'GET /count':
          return sendJson(res, 200, service.count(queryOf(url), ctx));
        case 'POST /resolve':
          return sendJson(res, 200, service.resolve(sender, body, ctx));
        case 'POST /withdraw':
          return sendJson(res, 200, service.withdraw(sender, body));
        case 'GET /obligations': {
          const p = url.searchParams;
          if (p.get('due') === '1') return sendJson(res, 200, service.due(sender));
          return sendJson(res, 200, service.obligations(foldNames({ thread: p.get('thread'), topics: p.get('topics'), project: p.get('project'), persona: p.get('persona'), brain: p.get('brain'), machine: p.get('machine'), since: p.get('since') }), ctx));
        }
        case 'GET /unpicked':
          return sendJson(res, 200, { events: service.unpicked({ olderMs: Number.parseInt(url.searchParams.get('older_ms') || '0', 10) || 0 }) });
        case 'POST /wait-rang':
          return sendJson(res, 200, service.waitRang(sender, body));
        case 'POST /wait-adopt':
          return sendJson(res, 200, service.waitAdopt(sender, body));
        case 'GET /notices':
          return sendJson(res, 200, { notices: service.notices({ all: url.searchParams.get('all') === '1' }) });
        case 'POST /decide': {
          const isForm = body.__form === true;
          try {
            const out = service.decide(body, ctx);
            if (isForm) return redirect(res, body.key ? `/?key=${encodeURIComponent(body.key)}` : '/');
            return sendJson(res, 200, out);
          } catch (e) {
            if (isForm && e instanceof HttpError) return sendHtml(res, e.status, renderError(e.status, e.message, body.key ? `/?key=${encodeURIComponent(body.key)}` : '/'));
            throw e;
          }
        }
        case 'POST /register-topic':
          return sendJson(res, 200, service.registerTopic(body, sender, ctx));
        case 'GET /message':
          return sendJson(res, 200, service.messageState(url.searchParams.get('id'), queryOf(url), sender, ctx));
        case 'POST /bounce':
          return sendJson(res, 200, service.bounce(body));
        case 'POST /turn':
          return sendJson(res, 200, service.turn(body, ctx));
        case 'GET /turns':
          return sendJson(res, 200, { turns: service.turns({ open: url.searchParams.get('open') === '1' }) });
        case 'GET /clients':
          return sendJson(res, 200, { clients: service.clients() });
        case 'POST /notice':
          return sendJson(res, 201, service.createExternalNotice(sender, body));
        case 'GET /events': {
          // since=latest: no events, only the current sequence number (start of a fresh wake module).
          if (url.searchParams.get('since') === 'latest') return sendJson(res, 200, { events: [], next: service.lastSeq });
          const since = Number.parseInt(url.searchParams.get('since') || '0', 10) || 0;
          const wait = Number.parseInt(url.searchParams.get('wait') || '0', 10) || 0;
          const events = await service.eventsSince(since, wait);
          return sendJson(res, 200, { events, next: events.length ? events[events.length - 1].seq : since });
        }
        default:
          throw new HttpError(404, `neznáma operácia ${route}`);
      }
    } catch (e) {
      if (e instanceof HttpError) {
        // A refused write from an outbox: its sender is told by a recent row (never for another model, I10: 426 writes nothing).
        if (sender && body && body.queued_at && e.status !== 426) { try { service.queuedRefused(url.pathname, body, e.status, e.message); } catch (err) { service.log(`queuedRefused: ${err.message}`); } }
        return sendJson(res, e.status, { error: e.message, ...e.extra });
      }
      service.log(`error: ${e.stack || e}`);
      return sendJson(res, 500, { error: 'vnútorná chyba služby' });
    }
  };
}

function queryOf(url) {
  const p = url.searchParams;
  const ids = p.get('ids') ? p.get('ids').split(',').filter(Boolean) : null;
  return foldNames({ project: p.get('project') || null, topic: p.get('topic') || null, thread: p.get('thread') || null, persona: p.get('persona') || null, brain: p.has('brain') ? p.get('brain') : null, machine: p.has('machine') ? p.get('machine') : null, ids, hold: p.get('hold') === '1' });
}

/** Request context (model 3): the caller's brain, its readable name and machine from the headers; absent → null. */
function ctxOf(req) {
  const h = (k) => { const v = req.headers[k]; return v == null || String(v).trim() === '' ? null : String(v).trim(); };
  return foldNames({ brain: h('x-comms-brain'), brain_name: h('x-comms-brain-name'), machine: normalizeMachine(h('x-comms-machine')) });
}

function findKey(req, url) {
  const auth = req.headers.authorization || '';
  if (auth.toLowerCase().startsWith('bearer ')) return auth.slice(7).trim();
  if (url.searchParams.get('key')) return url.searchParams.get('key');
  const cookie = req.headers.cookie || '';
  const m = /(?:^|;\s*)comms_key=([^;]+)/.exec(cookie);
  if (m) return decodeURIComponent(m[1]);
  return null;
}

async function readBody(req) {
  const chunks = [];
  let size = 0;
  for await (const chunk of req) {
    size += chunk.length;
    if (size > MAX_BODY) throw new HttpError(413, 'telo požiadavky je príliš veľké');
    chunks.push(chunk);
  }
  const raw = Buffer.concat(chunks).toString('utf8');
  const type = (req.headers['content-type'] || '').split(';')[0].trim();
  if (type === 'application/x-www-form-urlencoded') {
    const out = { __form: true };
    for (const [k, v] of new URLSearchParams(raw)) out[k] = v;
    return out;
  }
  if (!raw.trim()) return {};
  try {
    const parsed = JSON.parse(raw);
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) throw new Error();
    return parsed;
  } catch {
    throw new HttpError(400, 'telo požiadavky musí byť JSON objekt');
  }
}

function sendJson(res, status, data) {
  const body = JSON.stringify(data);
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Content-Length': Buffer.byteLength(body) });
  res.end(body);
}

function sendHtml(res, status, html) {
  res.writeHead(status, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end(html);
}

function redirect(res, location) {
  res.writeHead(303, { Location: location });
  res.end();
}
