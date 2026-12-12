// A send the phone repeats after it lost the answer (same Idempotency-Key) runs once (idempotency.ts, mobile.ts).
import assert from 'node:assert/strict';
import fs from 'node:fs';
import http from 'node:http';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { Readable } from 'node:stream';
import { after, beforeEach, test } from 'node:test';

const data = fs.mkdtempSync(path.join(os.tmpdir(), 'td-idem-data-'));
process.env.TASKDESK_DATA = data;
const { mobileHandler, mobileToken } = await import('./mobile.ts');
const { idempotent, resetIdempotency, tapBody, validKey, keepable, keptBytes, KEEP_MS, MAX_BYTES } = await import('./idempotency.ts');
after(() => fs.rmSync(data, { recursive: true, force: true }));
beforeEach(() => resetIdempotency());

/** The phone listener with a fake API that makes a "task" per call (the first after `slow` ms). */
async function listener(slow = 0) {
  const made: string[] = [];
  const api = async (_ctx: unknown, req: http.IncomingMessage, res: http.ServerResponse) => {
    const chunks: Buffer[] = [];
    for await (const c of req) chunks.push(c as Buffer);
    const body = JSON.parse(Buffer.concat(chunks).toString() || '{}') as { prompt?: string };
    if (slow && made.length === 0) await new Promise((r) => setTimeout(r, slow));
    made.push(body.prompt ?? '');
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ id: `t${made.length}`, prompt: body.prompt }));
  };
  const server = http.createServer(mobileHandler(api, () => {}, async () => undefined));
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  const base = `http://127.0.0.1:${(server.address() as { port: number }).port}`;
  const post = (p: string, body: unknown, key?: string) =>
    fetch(base + p, { method: 'POST', body: JSON.stringify(body), headers: { authorization: `Bearer ${mobileToken()}`, 'content-type': 'application/json', ...(key ? { 'idempotency-key': key } : {}) } });
  return { made, post, close: () => server.close() };
}

test('a new task sent again with the same key is made once and both get the same answer', async () => {
  const l = await listener();
  try {
    const a = await l.post('/api/tasks', { prompt: 'hi', id: 'abc' }, 'new-task:test-1');
    const b = await l.post('/api/tasks', { prompt: 'hi', id: 'abc' }, 'new-task:test-1');
    assert.deepEqual(await a.json(), { id: 't1', prompt: 'hi' });
    assert.deepEqual(await b.json(), { id: 't1', prompt: 'hi' });
    assert.equal(b.headers.get('idempotent-replay'), 'true');
    // Every answer says the server dedups, so the phone may send a lost one again.
    assert.equal(a.headers.get('x-taskdesk-idempotent'), '1');
    assert.equal(b.headers.get('x-taskdesk-idempotent'), '1');
    assert.deepEqual(l.made, ['hi']);
    // Another key, or no key: a new request.
    await l.post('/api/tasks', { prompt: 'hi' }, 'new-task:test-2');
    await l.post('/api/tasks', { prompt: 'hi' });
    assert.equal(l.made.length, 3);
    // The same key on another path is another request.
    await l.post('/api/tasks/t1/reply', { prompt: 'hi' }, 'new-task:test-1');
    assert.equal(l.made.length, 4);
  } finally {
    l.close();
  }
});

test('a repeat that comes while the first still runs waits for it and does not run again', async () => {
  const l = await listener(300);
  try {
    const [a, b] = await Promise.all([
      l.post('/api/tasks/t1/reply', { prompt: 'yes' }, 'reply:test-1'),
      new Promise((r) => setTimeout(r, 50)).then(() => l.post('/api/tasks/t1/reply', { prompt: 'yes' }, 'reply:test-1')),
    ]);
    assert.deepEqual(await a.json(), await b.json());
    assert.deepEqual(l.made, ['yes']);
  } finally {
    l.close();
  }
});

test("one person's key never answers another's request; GETs and bad keys run as they are", async () => {
  let runs = 0;
  const fake = (method: string, key?: string) =>
    ({ method, url: '/api/tasks', headers: key ? { 'idempotency-key': key } : {} }) as unknown as http.IncomingMessage;
  const res = () => {
    const r = new http.ServerResponse({ method: 'POST' } as http.IncomingMessage);
    return r;
  };
  const handle = (r: http.ServerResponse) => () => {
    runs++;
    r.statusCode = 200;
    r.end('{}');
  };
  for (const who of ['ann', 'bob']) {
    const r = res();
    await idempotent(who, fake('POST', 'test:same'), r, handle(r));
  }
  assert.equal(runs, 2);
  const g = res();
  await idempotent('ann', fake('GET', 'test:same'), g, handle(g));
  assert.equal(runs, 3);
  for (const k of ['short', 'has space in it', 'x'.repeat(200)]) assert.equal(validKey(k), false, k);
  assert.equal(validKey('new-task:test-1'), true);
  // After KEEP_MS the answer is gone: the same key runs again.
  const r1 = res();
  await idempotent('cy', fake('POST', 'test:later'), r1, handle(r1), 0);
  const r2 = res();
  await idempotent('cy', fake('POST', 'test:later'), r2, handle(r2), KEEP_MS + 1);
  assert.equal(runs, 5);
});

test('a first request that failed without an answer is not kept: the repeat runs', async () => {
  const fake = { method: 'POST', url: '/api/tasks', headers: { 'idempotency-key': 'test:fail' } } as unknown as http.IncomingMessage;
  const r1 = new http.ServerResponse({ method: 'POST' } as http.IncomingMessage);
  await assert.rejects(idempotent('', fake, r1, () => { throw new Error('boom'); }));
  let ran = false;
  const r2 = new http.ServerResponse({ method: 'POST' } as http.IncomingMessage);
  await idempotent('', fake, r2, () => { ran = true; r2.end('{}'); });
  assert.equal(ran, true);
});

/** The phone listener with a fake API that answers `status` after `slow` ms and counts its runs. */
async function counting(opts: { slow?: number; status?: number } = {}) {
  let runs = 0;
  const api = async (_ctx: unknown, req: http.IncomingMessage, res: http.ServerResponse) => {
    for await (const _ of req) void _;
    runs++;
    const n = runs;
    if (opts.slow) await new Promise((r) => setTimeout(r, opts.slow));
    res.writeHead(opts.status ?? 200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ run: n }));
  };
  const server = http.createServer(mobileHandler(api, () => {}, async () => undefined));
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  const port = (server.address() as { port: number }).port;
  const post = (body: unknown, key: string) =>
    fetch(`http://127.0.0.1:${port}/api/tasks`, { method: 'POST', body: JSON.stringify(body), headers: { authorization: `Bearer ${mobileToken()}`, 'content-type': 'application/json', 'idempotency-key': key } });
  return { runs: () => runs, post, port, close: () => server.close() };
}

test('the phone leaving while the first still runs: its answer is kept, the repeat does not run it again', async () => {
  const l = await counting({ slow: 300 });
  try {
    const body = JSON.stringify({ prompt: 'x' });
    const sock = net.connect(l.port, '127.0.0.1');
    await new Promise((r) => sock.once('connect', r));
    sock.write(`POST /api/tasks HTTP/1.1\r\nhost: 127.0.0.1\r\nauthorization: Bearer ${mobileToken()}\r\ncontent-type: application/json\r\nidempotency-key: test:gone\r\ncontent-length: ${body.length}\r\n\r\n${body}`);
    await new Promise((r) => setTimeout(r, 50));
    sock.destroy();
    const again = await l.post({ prompt: 'x' }, 'test:gone');
    assert.deepEqual(await again.json(), { run: 1 });
    assert.equal(again.headers.get('idempotent-replay'), 'true');
    assert.equal(l.runs(), 1);
  } finally {
    l.close();
  }
});

test('repeats waiting for a first that kept nothing: one of them runs, the others get its answer', async () => {
  // The first answers 409 (not kept); three repeats wait for it meanwhile.
  let runs = 0;
  const fake = () => ({ method: 'POST', url: '/api/x', headers: { 'idempotency-key': 'test:wait' } }) as unknown as http.IncomingMessage;
  const res = () => new http.ServerResponse({ method: 'POST' } as http.IncomingMessage);
  const run = (r: http.ServerResponse, status: number) => async () => {
    runs++;
    await new Promise((t) => setTimeout(t, 100));
    r.statusCode = status;
    r.end(`{"run":${runs}}`);
  };
  const r0 = res();
  const first = idempotent('', fake(), r0, run(r0, 409));
  await new Promise((t) => setTimeout(t, 10));
  const rs = [res(), res(), res()];
  await Promise.all([first, ...rs.map((r) => idempotent('', fake(), r, run(r, 200)))]);
  assert.equal(runs, 2, 'the first, then one repeat');
});

test('only answers that would be the same again are kept; another body with the same key is refused', async () => {
  assert.equal(keepable(201), true);
  assert.equal(keepable(404), true);
  for (const s of [408, 409, 429, 500, 502, 503]) assert.equal(keepable(s), false, String(s));
  const err = await counting({ status: 500 });
  try {
    await err.post({ prompt: 'x' }, 'test:err');
    await err.post({ prompt: 'x' }, 'test:err');
    assert.equal(err.runs(), 2, 'a 500 runs again');
  } finally {
    err.close();
  }
  const ok = await counting();
  try {
    await ok.post({ prompt: 'x' }, 'test:body');
    const other = await ok.post({ prompt: 'y' }, 'test:body');
    assert.equal(other.status, 422);
    const same = await ok.post({ prompt: 'x' }, 'test:body');
    assert.equal(same.status, 200);
    assert.equal(same.headers.get('idempotent-replay'), 'true');
    assert.equal(ok.runs(), 1);
  } finally {
    ok.close();
  }
});

test('the kept answers stay under MAX_BYTES', async () => {
  const big = 'x'.repeat(400 * 1024);
  const n = Math.ceil(MAX_BYTES / big.length) + 5;
  for (let i = 0; i < n; i++) {
    const r = new http.ServerResponse({ method: 'POST' } as http.IncomingMessage);
    const req = { method: 'POST', url: '/api/x', headers: { 'idempotency-key': `test:big-${i}` } } as unknown as http.IncomingMessage;
    await idempotent('', req, r, () => { r.end(big); });
  }
  assert.ok(keptBytes() <= MAX_BYTES, String(keptBytes()));
});

/** Sends raw HTTP bytes with `connection: close`, optionally flushing `rest` cleanly after response headers arrive. */
async function rawSend(port: number, first: string, rest?: string): Promise<string> {
  const sock = net.connect(port, '127.0.0.1');
  await new Promise<void>((res, rej) => (sock.once('connect', res), sock.once('error', rej)));
  let buf = '';
  let flushed = false;
  try {
    return await new Promise<string>((res, rej) => {
      sock.on('error', (err: NodeJS.ErrnoException) => {
        if (flushed && buf.includes('\r\n\r\n') && (err.code === 'ECONNRESET' || err.code === 'EPIPE')) return res(buf);
        rej(err);
      });
      sock.on('data', (c) => {
        buf += c.toString('utf8');
        if (rest !== undefined && !flushed && buf.includes('\r\n\r\n')) {
          flushed = true;
          if (!sock.destroyed && !sock.writableEnded) sock.end(rest);
        }
      });
      sock.once('end', () => res(buf));
      if (rest === undefined) sock.end(first);
      else sock.write(first);
    });
  } finally {
    sock.destroy();
  }
}

/** Reads from `sock` until HTTP response headers end (`\r\n\r\n`). */
function readHead(sock: net.Socket): Promise<string> {
  return new Promise<string>((res, rej) => {
    let buf = '';
    const cleanup = () => { sock.off('data', onData); sock.off('end', onEnd); sock.off('error', onErr); };
    const onData = (d: Buffer) => {
      buf += d.toString('utf8');
      if (buf.includes('\r\n\r\n')) { cleanup(); res(buf); }
    };
    const onEnd = () => { cleanup(); res(buf); };
    const onErr = (err: Error) => { cleanup(); rej(err); };
    sock.on('data', onData);
    sock.once('end', onEnd);
    sock.once('error', onErr);
  });
}

test('unread request bodies dumped by Node replay identically (large, split-packet, chunked, keep-alive)', async () => {
  let runs = 0;
  const api = (_ctx: unknown, req: http.IncomingMessage, res: http.ServerResponse) => {
    if (req.url === '/api/tasks') return void (async () => { for await (const _ of req) void _; res.writeHead(200, { 'content-type': 'application/json' }); res.end('{"ok":true}'); })();
    runs++;
    res.writeHead(404, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ error: 'No such task', run: runs }));
  };
  const srv = http.createServer(mobileHandler(api, () => {}, async () => undefined));
  await new Promise<void>((r) => srv.listen(0, '127.0.0.1', r));
  const port = (srv.address() as { port: number }).port;
  const auth = `Bearer ${mobileToken()}`;
  const post = (p: string, body: string, key: string) =>
    fetch(`http://127.0.0.1:${port}${p}`, { method: 'POST', body, headers: { authorization: auth, 'content-type': 'application/json', 'idempotency-key': key } });
  const agent = new http.Agent({ keepAlive: true, maxSockets: 1 });
  const kaPost = (p: string, body: string, key: string) =>
    new Promise<{ status: number; replay: string | undefined }>((res, rej) => {
      const req = http.request({ host: '127.0.0.1', port, path: p, method: 'POST', agent, headers: { authorization: auth, 'content-type': 'application/json', 'idempotency-key': key, 'content-length': Buffer.byteLength(body) } }, (r) => {
        r.resume();
        r.once('end', () => res({ status: r.statusCode ?? 0, replay: r.headers['idempotent-replay'] as string | undefined }));
      });
      req.on('error', rej);
      req.end(body);
    });
  try {
    // >64 KiB unread body on keep-alive: first dumps, second replays, third reuses the socket cleanly.
    const big = JSON.stringify({ text: 'a'.repeat(64 * 1024) });
    assert.equal((await kaPost('/api/tasks/missing/reply', big, 'test:unread-big')).status, 404);
    assert.deepEqual(await kaPost('/api/tasks/missing/reply', big, 'test:unread-big'), { status: 404, replay: 'true' });
    assert.equal((await kaPost('/api/tasks', '{"prompt":"after"}', 'test:keepalive-next')).status, 200);
    // Split-packet unread body (Content-Length) and chunked unread body.
    const small = JSON.stringify({ prompt: 'hello world' });
    const hdr = (key: string, extra: string) =>
      `POST /api/tasks/missing/reply HTTP/1.1\r\nhost: 127.0.0.1\r\nconnection: close\r\nauthorization: ${auth}\r\ncontent-type: application/json\r\nidempotency-key: ${key}\r\n${extra}\r\n\r\n`;
    assert.match(await rawSend(port, hdr('test:unread-split', `content-length: ${Buffer.byteLength(small)}`), small), /^HTTP\/1\.1 404 /);
    const split2 = await post('/api/tasks/missing/reply', small, 'test:unread-split');
    assert.equal(split2.status, 404);
    assert.equal(split2.headers.get('idempotent-replay'), 'true');
    assert.match(await rawSend(port, hdr('test:unread-chunked', 'transfer-encoding: chunked') + '5\r\nhello\r\n', '5\r\nworld\r\n0\r\n\r\n'), /^HTTP\/1\.1 404 /);
    const chunk2 = await post('/api/tasks/missing/reply', 'helloworld', 'test:unread-chunked');
    assert.equal(chunk2.status, 404);
    assert.equal(chunk2.headers.get('idempotent-replay'), 'true');
    assert.equal(runs, 3);
    // Real mobile.ts `!allowed` 404 path (never reads req).
    assert.equal((await post('/api/not-allowed', big, 'test:unallowed-big')).status, 404);
    const unallowed2 = await post('/api/not-allowed', big, 'test:unallowed-big');
    assert.equal(unallowed2.status, 404);
    assert.equal(unallowed2.headers.get('idempotent-replay'), 'true');
  } finally {
    agent.destroy();
    srv.closeAllConnections();
    srv.close();
  }
});

test('stalled unread bodies, unknown-digest repeats and aborted repeats do not wait on digest timeouts', async () => {
  let runs = 0;
  let abortReqs = 0;
  let waitReqs = 0;
  let abortedRepeatWrote = false;
  let waitRepeatWrote = false;
  let waitRepeatResumed = false;
  let onEnter: (() => void) | null = null;
  let onDone: (() => void) | null = null;
  let onWaitFirstIn: (() => void) | null = null;
  let releaseWaitFirst: () => void = () => {};
  let onWaitRepeatEnter: (() => void) | null = null;
  let onWaitRepeatClose: (() => void) | null = null;
  let onWaitRepeatDone: (() => void) | null = null;
  const repeatEntered = new Promise<void>((r) => (onEnter = r));
  const repeatFinished = new Promise<void>((r) => (onDone = r));
  const waitFirstIn = new Promise<void>((r) => (onWaitFirstIn = r));
  const waitFirstGate = new Promise<void>((r) => (releaseWaitFirst = r));
  const waitRepeatEntered = new Promise<void>((r) => (onWaitRepeatEnter = r));
  const waitRepeatClosed = new Promise<void>((r) => (onWaitRepeatClose = r));
  const waitRepeatFinished = new Promise<void>((r) => (onWaitRepeatDone = r));
  const srv = http.createServer((req, res) => {
    tapBody(req);
    const isAbortedRepeat = req.url === '/repeat-abort' && ++abortReqs === 2;
    const isWaitRepeat = req.url === '/wait-abort' && ++waitReqs === 2;
    if (isAbortedRepeat) {
      const origEnd = res.end.bind(res);
      res.end = ((...a: Parameters<typeof res.end>) => ((abortedRepeatWrote = true), origEnd(...a))) as typeof res.end;
      onEnter?.();
    }
    if (isWaitRepeat) {
      const origEnd = res.end.bind(res);
      const origResume = req.resume.bind(req);
      res.end = ((...a: Parameters<typeof res.end>) => ((waitRepeatWrote = true), origEnd(...a))) as typeof res.end;
      req.resume = (() => ((waitRepeatResumed = true), origResume())) as typeof req.resume;
      req.once('close', () => onWaitRepeatClose?.());
      onWaitRepeatEnter?.();
    }
    void idempotent('', req, res, async () => {
      if (req.url === '/unread-stall') { res.writeHead(404, { 'content-type': 'application/json' }); res.end(JSON.stringify({ run: ++runs })); return; }
      for await (const _ of req) void _;
      if (req.url === '/wait-abort') { onWaitFirstIn?.(); await waitFirstGate; }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ run: ++runs }));
    }).finally(() => {
      if (isAbortedRepeat) onDone?.();
      if (isWaitRepeat) onWaitRepeatDone?.();
    });
  });
  await new Promise<void>((r) => srv.listen(0, '127.0.0.1', r));
  const port = (srv.address() as { port: number }).port;
  const socks: net.Socket[] = [];
  const connect = async () => {
    const s = net.connect(port, '127.0.0.1');
    socks.push(s);
    await new Promise<void>((r) => s.once('connect', r));
    return s;
  };
  try {
    const [stalled1, stalled2] = await Promise.all([connect(), connect()]);
    const stallReq = 'POST /unread-stall HTTP/1.1\r\nhost: 127.0.0.1\r\nidempotency-key: test:stalled-404\r\ncontent-length: 65536\r\n\r\n0123456789';
    const got1 = readHead(stalled1);
    stalled1.write(stallReq);
    assert.match(await got1, /^HTTP\/1\.1 404 /);
    // Repeat with a stalled body against an unknown-digest entry replays immediately (no 5 s or 30 s wait).
    const t0 = Date.now();
    const got2 = readHead(stalled2);
    stalled2.write(stallReq);
    const replayRaw = await got2;
    assert.match(replayRaw, /^HTTP\/1\.1 404 /);
    assert.match(replayRaw, /\r\nidempotent-replay: true\r\n/i);
    assert.ok(Date.now() - t0 < 2000, `expected fast replay without digest wait, took ${Date.now() - t0}ms`);
    // Aborted repeat settles immediately without writing replay data to a dead response.
    const postAbort = (body: string) => fetch(`http://127.0.0.1:${port}/repeat-abort`, { method: 'POST', body, headers: { 'idempotency-key': 'test:abort-repeat' } });
    assert.equal((await postAbort('{"prompt":"hi"}')).status, 200);
    const aborter = await connect();
    aborter.write('POST /repeat-abort HTTP/1.1\r\nhost: 127.0.0.1\r\nidempotency-key: test:abort-repeat\r\ncontent-length: 1000\r\n\r\npartial');
    await repeatEntered;
    const t1 = Date.now();
    aborter.destroy();
    await repeatFinished;
    assert.ok(Date.now() - t1 < 2000, 'aborted repeat must settle immediately');
    assert.equal(abortedRepeatWrote, false, 'aborted repeat must not write to a destroyed response');
    assert.equal((await postAbort('{"prompt":"other"}')).status, 422);
    // Repeat that disconnects while queued on an in-flight first request exits before resuming or replaying.
    const waitFirst = fetch(`http://127.0.0.1:${port}/wait-abort`, { method: 'POST', body: '{"prompt":"wait"}', headers: { 'idempotency-key': 'test:wait-abort' } });
    await waitFirstIn;
    const waitAborter = await connect();
    waitAborter.write('POST /wait-abort HTTP/1.1\r\nhost: 127.0.0.1\r\nidempotency-key: test:wait-abort\r\ncontent-length: 1000\r\n\r\npartial');
    await waitRepeatEntered;
    waitAborter.destroy();
    await waitRepeatClosed;
    const t2 = Date.now();
    releaseWaitFirst();
    assert.equal((await waitFirst).status, 200);
    await waitRepeatFinished;
    assert.ok(Date.now() - t2 < 2000, 'disconnected waiting repeat must settle immediately');
    assert.equal(waitRepeatResumed, false, 'disconnected waiting repeat must not resume req');
    assert.equal(waitRepeatWrote, false, 'disconnected waiting repeat must not write to a destroyed response');
    assert.equal(runs, 3);
  } finally {
    releaseWaitFirst();
    for (const s of socks) s.destroy();
    srv.closeAllConnections();
    srv.close();
  }
});

test('complete large, chunked and same-packet bodies reject mismatches with 422; late-tapped streams stay unknown', async () => {
  const l = await counting();
  const auth = `Bearer ${mobileToken()}`;
  try {
    const bigA = { text: 'a'.repeat(64 * 1024) };
    const bigB = { text: 'a'.repeat(64 * 1024 - 1) + 'b' };
    assert.equal((await l.post(bigA, 'test:full-big')).status, 200);
    assert.equal((await l.post(bigB, 'test:full-big')).status, 422);
    assert.equal((await l.post(bigA, 'test:full-big')).headers.get('idempotent-replay'), 'true');
    assert.match(await rawSend(l.port, `POST /api/tasks HTTP/1.1\r\nhost: 127.0.0.1\r\nconnection: close\r\nauthorization: ${auth}\r\ncontent-type: application/json\r\nidempotency-key: test:full-chunked\r\ntransfer-encoding: chunked\r\n\r\n9\r\n{"prompt"\r\n6\r\n:"ok"}\r\n0\r\n\r\n`), /^HTTP\/1\.1 200 /);
    assert.equal((await l.post({ prompt: 'no' }, 'test:full-chunked')).status, 422);
    assert.equal((await l.post({ prompt: 'ok' }, 'test:full-chunked')).headers.get('idempotent-replay'), 'true');
    assert.equal(l.runs(), 2);
  } finally {
    l.close();
  }
  // Same-packet unread body: all declared bytes arrived before dump, so a different body still gets 422.
  const unreadSrv = http.createServer(mobileHandler((_c, _q, res) => { res.writeHead(404, { 'content-type': 'application/json' }); res.end('{}'); }, () => {}, async () => undefined));
  await new Promise<void>((r) => unreadSrv.listen(0, '127.0.0.1', r));
  const port = (unreadSrv.address() as { port: number }).port;
  try {
    const body = JSON.stringify({ prompt: 'same-packet' });
    const post = (b: string) => fetch(`http://127.0.0.1:${port}/api/tasks/missing/reply`, { method: 'POST', body: b, headers: { authorization: auth, 'content-type': 'application/json', 'idempotency-key': 'test:same-pkt' } });
    assert.match(await rawSend(port, `POST /api/tasks/missing/reply HTTP/1.1\r\nhost: 127.0.0.1\r\nconnection: close\r\nauthorization: ${auth}\r\ncontent-type: application/json\r\nidempotency-key: test:same-pkt\r\ncontent-length: ${Buffer.byteLength(body)}\r\n\r\n${body}`), /^HTTP\/1\.1 404 /);
    assert.equal((await post('{"prompt":"other"}')).status, 422);
    assert.equal((await post(body)).headers.get('idempotent-replay'), 'true');
  } finally {
    unreadSrv.closeAllConnections();
    unreadSrv.close();
  }
  // Pre-buffered (`readableLength > 0`), pre-read (`readableDidRead`) and pre-destroyed streams before `tapBody`.
  const mk = (key: string) => Object.assign(new Readable({ read() {} }), { method: 'POST', url: '/api/late', headers: { 'idempotency-key': key } }) as unknown as http.IncomingMessage;
  for (const [key, prep] of [
    ['test:prebuffered', (q: http.IncomingMessage) => q.push(Buffer.from('already-'))],
    ['test:preread', (q: http.IncomingMessage) => { q.push(Buffer.from('already-')); q.read(); }],
  ] as const) {
    const [req1, req2] = [mk(key), mk(key)];
    prep(req1);
    tapBody(req1);
    req1.push(Buffer.from('seen'));
    req1.push(null);
    const [r1, r2] = [new http.ServerResponse({ method: 'POST' } as http.IncomingMessage), new http.ServerResponse({ method: 'POST' } as http.IncomingMessage)];
    await idempotent('', req1, r1, () => { r1.statusCode = 200; r1.end('{"ok":true}'); });
    tapBody(req2);
    req2.push(Buffer.from('already-seen'));
    req2.push(null);
    await idempotent('', req2, r2, () => assert.fail('must replay'));
    assert.equal(r2.statusCode, 200, key);
  }
  const dead = mk('test:predestroyed');
  const closed = new Promise<void>((r) => dead.once('close', r));
  dead.destroy();
  await closed;
  const tDead = Date.now();
  const rDead = new http.ServerResponse({ method: 'POST' } as http.IncomingMessage);
  await idempotent('', dead, rDead, () => { rDead.statusCode = 400; rDead.end('{}'); });
  assert.ok(Date.now() - tDead < 2000, `pre-destroyed stream must settle immediately, took ${Date.now() - tDead}ms`);
});
