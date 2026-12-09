import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { setTimeout as wait } from 'node:timers/promises';
import { ByteMeter } from '../budget/meter.js';
import { BriefShelf } from '../budget/shelf.js';
import { Conditions } from '../intent/conditions.js';
import { PrefetchRound } from '../navigation/round.js';
import { TransferJournal } from '../transfer/journal.js';
import { BriefTransport, parseDeclaredLength } from '../transfer/reader.js';
import { encodeBrief } from '../catalog/brief.js';

function tick() {
  return new Promise(resolve => setImmediate(resolve));
}

async function until(predicate, label, timeout = 4000) {
  const deadline = Date.now() + timeout;
  let lastError;
  while (Date.now() < deadline) {
    try {
      const value = await predicate();
      if (value) {
        return value;
      }
    } catch (error) {
      lastError = error;
    }
    await wait(10);
  }
  throw new Error('Timed out waiting for ' + label + (lastError ? ' (' + lastError.message + ')' : ''));
}

function selection(key, bytes, revision = 'r1') {
  const [station, edition] = key.split('/');
  return { key, station, edition, revision, bytes, stops: 1, ttlMs: 1000 };
}

/**
 * Fake transport in the same spirit as tests/core.test.js, extended with the
 * header hook contract (5th argument) so header-time decisions are drivable.
 */
function createHarness({ limit = 10000, lanes = 2, shelfCapacity = 8, now = () => 0 } = {}) {
  const meter = new ByteMeter(limit, lanes);
  const shelf = new BriefShelf({ capacity: shelfCapacity, now });
  const conditions = new Conditions();
  const events = [];
  const cancelled = [];
  const emit = (type, data) => events.push({ type, data, at: now() });
  const flights = [];
  const transport = {
    start(sel, purpose, profile, progress = () => {}, hooks = {}) {
      const pending = Promise.withResolvers();
      const id = 'run.' + (flights.length + 1);
      const flight = {
        id,
        selection: sel,
        purpose,
        profile,
        progress,
        hooks,
        done: pending.promise,
        cancelled: false,
        cancel() {
          if (this.cancelled) {
            return;
          }
          this.cancelled = true;
          cancelled.push(id);
          pending.reject(new Error('aborted by policy'));
        },
        async headers(declared) {
          const decision = await this.hooks.onHeaders?.({ declared, response: {} });
          if (decision?.stop) {
            this.cancel();
          }
          return decision;
        },
        chunk(cumulative) {
          this.progress(cumulative);
        },
        finish(brief, total) {
          if (total !== undefined) {
            this.progress(total);
          }
          pending.resolve({ id, brief: brief ?? { ...this.selection } });
        },
        fail(error) {
          pending.reject(error);
        },
      };
      flights.push(flight);
      return flight;
    },
  };
  const round = new PrefetchRound({ meter, shelf, conditions, transport, emit, now });
  return { meter, shelf, conditions, events, cancelled, flights, transport, round };
}

test('meter reconciles a trusted length at headers and enforces fragment allowance', () => {
  const meter = new ByteMeter(1000, 2);
  const ticket = meter.reserve('a/day', 800);
  assert.equal(meter.snapshot().available, 200);

  const shrink = meter.acknowledge(ticket.ticket, 300);
  assert.equal(shrink.released, 500);
  assert.equal(shrink.payable, true);
  assert.equal(meter.snapshot().reserved, 300);
  assert.equal(meter.snapshot().available, 700);

  const grow = meter.acknowledge(ticket.ticket, 900);
  assert.equal(grow.grown, 600);
  assert.equal(grow.payable, true);
  assert.equal(meter.snapshot().available, 100);

  const over = meter.acknowledge(ticket.ticket, 1200);
  assert.equal(over.payable, false);
  assert.equal(over.overage, 200);

  const other = new ByteMeter(400, 1);
  const u = other.reserve('u/day', 200);
  assert.equal(other.accept(u.ticket, 100).accepted, true);
  assert.equal(other.accept(u.ticket, 400).accepted, true);
  const denied = other.accept(u.ticket, 500);
  assert.equal(denied.accepted, false);
  assert.equal(denied.reason, 'allowance');
  assert.deepEqual(other.finish(u.ticket), { key: 'u/day', paid: 500, released: 0 });
});

test('parseDeclaredLength only trusts canonical finite lengths', () => {
  assert.equal(parseDeclaredLength(null), null);
  assert.equal(parseDeclaredLength(undefined), null);
  assert.equal(parseDeclaredLength('3135'), 3135);
  assert.equal(parseDeclaredLength(' 12 '), 12);
  assert.equal(parseDeclaredLength('abc'), null);
  assert.equal(parseDeclaredLength('12, 34'), null);
  assert.equal(parseDeclaredLength('99999999999999999999'), null);
});

test('shrunk trusted header releases balance before the round ends and dispatches the next station', async () => {
  const f = createHarness({ limit: 12000, lanes: 2 });
  const a = selection('a/day', 10000);
  const b = selection('b/day', 5000);

  const running = f.round.run([a, b], { kind: 'round' });
  await tick();
  assert.equal(f.flights.length, 1);
  assert.equal(f.flights[0].selection.key, 'a/day');
  // The second station cannot fit against the catalog estimate reservation.
  assert.equal(f.meter.snapshot().available, 2000);

  const decision = await f.flights[0].headers(300);
  assert.equal(decision.stop, false);
  // The surplus is released at header time and the affordable next request
  // has actually been started while station a is still in flight.
  assert.equal(f.flights.length, 2);
  assert.equal(f.flights[1].selection.key, 'b/day');
  const state = f.meter.snapshot();
  assert.equal(state.reserved, 5300);
  assert.ok(state.available >= 5000);

  const lengthEvent = f.events.find(e => e.type === 'warm-length' && e.data.key === 'a/day');
  assert.equal(lengthEvent.data.trusted, true);
  assert.equal(lengthEvent.data.released, 9700);
  const lengthIndex = f.events.indexOf(lengthEvent);
  const bStart = f.events.find(e => e.type === 'warm-start' && e.data.key === 'b/day');
  assert.ok(f.events.indexOf(bStart) > lengthIndex);
  assert.equal(f.events.some(e => e.type === 'warm-overflow'), false);

  f.flights[0].finish({ ...a, bytes: 300 }, 300);
  f.flights[1].finish({ ...b, bytes: 5000 }, 5000);
  const summary = await running;

  assert.equal(summary.total, 2);
  assert.equal(summary.ready, 2);
  assert.deepEqual(summary.skipped + summary.stopped + summary.lost, 0);
  assert.ok(f.shelf.has(a));
  assert.ok(f.shelf.has(b));
  assert.equal(f.shelf.consume(a).brief.bytes, 300);
  assert.equal(f.meter.snapshot().active, 0);
  assert.equal(f.meter.snapshot().paid, 5300);
});

test('trusted header longer than the payable allowance stops reading and never retains', async () => {
  const f = createHarness({ limit: 1000, lanes: 2 });
  const c = selection('c/day', 100);

  const running = f.round.run([c], { kind: 'round' });
  await tick();
  assert.equal(f.flights.length, 1);

  const decision = await f.flights[0].headers(99999);
  assert.equal(decision.stop, true);
  assert.equal(decision.reason, 'allowance');
  assert.deepEqual(f.cancelled, [f.flights[0].id]);

  const summary = await running;
  assert.equal(summary.stopped, 1);
  assert.equal(summary.outcomes[0].reason, 'allowance');
  assert.equal(f.shelf.has(c), false);
  assert.equal(f.meter.snapshot().active, 0);
  assert.equal(f.meter.snapshot().paid, 0);
  assert.ok(f.events.some(e => e.type === 'warm-overflow' && e.data.phase === 'headers'));
  assert.ok(f.events.some(e => e.type === 'warm-lost' && e.data.status === 'stopped'));
});

test('without a trusted length the estimate reservation stays and only affordable fragments continue', async () => {
  const f = createHarness({ limit: 400, lanes: 1 });
  const u = selection('u/day', 200);

  const running = f.round.run([u], { kind: 'round' });
  await tick();
  // The origin sent no parseable Content-Length: the header hook reports null.
  const noLength = await f.flights[0].headers(null);
  assert.equal(noLength.stop, false);
  const lengthEvent = f.events.find(e => e.type === 'warm-length');
  assert.equal(lengthEvent.data.trusted, false);
  // The original catalog estimate reservation stays in place.
  assert.equal(f.meter.snapshot().reserved, 200);
  assert.equal(f.meter.snapshot().available, 200);

  f.flights[0].chunk(100);
  f.flights[0].chunk(200);
  f.flights[0].chunk(300);
  f.flights[0].chunk(400);
  assert.equal(f.shelf.has(u), false);
  assert.throws(() => f.flights[0].chunk(500), /超出可付额度/);
  assert.equal(f.cancelled.length, 1);

  const summary = await running;
  assert.equal(summary.stopped, 1);
  assert.equal(f.shelf.has(u), false);
  // The crossing fragment was already received and is charged as read.
  assert.equal(f.meter.snapshot().paid, 500);
  assert.equal(f.meter.snapshot().active, 0);
  assert.ok(f.events.some(e => e.type === 'warm-overflow' && e.data.phase === 'body'));
});

test('a brief is only opened from the shelf after the flight delivers a verified brief', async () => {
  const f = createHarness({ limit: 10000, lanes: 2 });
  const v = selection('v/day', 100);
  const running = f.round.run([v], { kind: 'round' });
  await tick();

  f.flights[0].chunk(100);
  assert.equal(f.shelf.has(v), false);
  f.flights[0].finish({ ...v, bytes: 100 }, 100);
  const summary = await running;

  assert.equal(summary.ready, 1);
  assert.equal(f.shelf.has(v), true);
  const stored = f.shelf.consume(v);
  assert.equal(stored.brief.key, 'v/day');
  assert.equal(stored.receipt, f.flights[0].id);
});

test('retained and background selections are skipped without starting requests', async () => {
  const f = createHarness({ limit: 10000, lanes: 2 });
  const x = selection('x/day', 10);
  f.shelf.put(x, { ...x }, 'receipt-x');
  const y = selection('y/day', 100);

  const running = f.round.run([x, y], { kind: 'round' });
  await tick();
  assert.equal(f.flights.length, 1);
  assert.equal(f.flights[0].selection.key, 'y/day');
  assert.ok(f.events.some(e => e.type === 'warm-skipped' && e.data.key === 'x/day' && e.data.reason === 'retained'));
  f.flights[0].finish();
  const summary = await running;
  assert.equal(summary.skipped, 1);
  assert.equal(summary.ready, 1);

  const bg = createHarness({ limit: 10000, lanes: 2 });
  bg.conditions.background(true);
  const z = selection('z/day', 100);
  const bgSummary = await bg.round.run([z], { kind: 'round' });
  assert.equal(bgSummary.skipped, 1);
  assert.equal(bgSummary.outcomes[0].reason, 'background');
  assert.equal(bg.flights.length, 0);
});

test('stopping one station leaves the rest of the round running', async () => {
  const f = createHarness({ limit: 10000, lanes: 2 });
  const a = selection('a/day', 100);
  const b = selection('b/day', 100);
  const running = f.round.run([a, b], { kind: 'round' });
  await tick();
  assert.equal(f.flights.length, 2);

  assert.equal(f.round.stop('a/day'), true);
  assert.equal(f.round.stop('missing/day'), false);
  f.flights[1].finish({ ...b, bytes: 100 }, 100);

  const summary = await running;
  assert.equal(summary.stopped, 1);
  assert.equal(summary.ready, 1);
  assert.equal(f.round.snapshot().active.length, 0);
  assert.equal(f.shelf.has(a), false);
  assert.equal(f.shelf.has(b), true);
});

// ---- Real loopback transport: BriefTransport + PrefetchRound over HTTP ----

function makeDoc(station, revision, count, estimate) {
  const calls = Array.from({ length: count }, (_, i) => ({
    sequence: i + 1,
    place: station + '区' + (i + 1) + '号站',
    arrival: 600 + i * 12,
    departure: 606 + i * 12,
    platform: '1A',
    notice: '按时刻表交接乘务记录并核对换乘方向。',
  }));
  const body = encodeBrief({ schema: 1, station, edition: 'day', revision, calls });
  const sel = {
    key: station + '/day',
    station,
    edition: 'day',
    revision,
    bytes: estimate ?? body.length,
    stops: count,
    ttlMs: 30000,
  };
  return { body, selection: sel };
}

function startMockServer(routes) {
  const requests = [];
  const server = http.createServer((req, res) => {
    const url = new URL(req.url, 'http://127.0.0.1');
    const key = decodeURIComponent(url.pathname.replace('/api/brief/', ''));
    const id = url.searchParams.get('id');
    const route = routes.get(key);
    const record = { key, id, at: performance.now(), ended: null, aborted: false };
    requests.push(record);
    req.on('close', () => {
      if (!res.writableFinished) {
        record.aborted = true;
      }
    });
    if (!route) {
      res.writeHead(404);
      res.end();
      return;
    }
    const { body } = route.doc;
    const headers = {
      'Content-Type': 'application/json; charset=utf-8',
      'Cache-Control': 'no-store',
      'X-WarmRoute-Transfer': id,
      'X-WarmRoute-Revision': route.revision ?? route.doc.selection.revision,
    };
    if (route.headerLength === 'none') {
      // Chunked encoding: no trusted Content-Length.
    } else if (route.headerLength !== undefined) {
      headers['Content-Length'] = route.headerLength;
    } else {
      headers['Content-Length'] = body.length;
    }
    res.writeHead(200, headers);
    // Push the header block immediately so header-time policy can run before
    // the gated/streamed body (as a real origin flushes headers first).
    res.flushHeaders();

    const drain = () => new Promise(resolve => res.once('drain', resolve));
    (async () => {
      try {
        if (route.gate) {
          await route.gate;
        }
        const chunkSize = route.chunkSize ?? body.length;
        for (let offset = 0; offset < body.length; offset += chunkSize) {
          const part = body.subarray(offset, Math.min(offset + chunkSize, body.length));
          if (!res.write(part)) {
            await drain();
          }
          // Pace only between chunks: no artificial wait after the last byte,
          // so record.ended marks the true response completion point.
          if (route.delay && offset + chunkSize < body.length) {
            await wait(route.delay);
          }
        }
        res.end();
        record.ended = performance.now();
      } catch (error) {
        record.error = String(error?.message || error);
        res.destroy();
      }
    })();
  });
  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      resolve({ server, port: server.address().port, requests });
    });
  });
}

async function closeMock(server) {
  server.closeAllConnections?.();
  await new Promise(resolve => server.close(() => resolve()));
}

function httpHarness(port, { limit, lanes }) {
  const origin = 'http://127.0.0.1:' + port;
  const journal = new TransferJournal({ run: 'round-test', origin, now: () => performance.now() });
  const transport = new BriefTransport({ journal });
  const meter = new ByteMeter(limit, lanes);
  const shelf = new BriefShelf({ capacity: 8, now: () => performance.now() });
  const round = new PrefetchRound({
    meter, shelf, conditions: new Conditions(), transport,
    emit: () => {}, now: () => performance.now(),
  });
  return { journal, transport, meter, shelf, round };
}

test('real HTTP: header shrink pumps the next station before the held body finishes and both verify', async () => {
  let releaseShrink;
  const shrinkGate = new Promise(resolve => { releaseShrink = resolve; });
  const shrink = makeDoc('shrink', 'rev-shrink', 2, 10000);
  const next = makeDoc('next', 'rev-next', 1, 5000);
  const routes = new Map([
    ['shrink/day', { doc: shrink, gate: shrinkGate, chunkSize: 64, delay: 5 }],
    ['next/day', { doc: next, chunkSize: 4096 }],
  ]);
  const mock = await startMockServer(routes);
  try {
    const h = httpHarness(mock.port, { limit: 12000, lanes: 2 });
    const running = h.round.run([shrink.selection, next.selection], { kind: 'round' });
    const nextRecord = await until(
      () => mock.requests.find(row => row.key === 'next/day'),
      'next station request after shrink headers',
    );
    const shrinkRecord = mock.requests.find(row => row.key === 'shrink/day');
    assert.equal(shrinkRecord.ended, null, 'shrink body is still held');
    releaseShrink();
    const summary = await running;
    assert.equal(summary.ready, 2, JSON.stringify(summary));
    assert.ok(h.shelf.has(shrink.selection));
    assert.ok(h.shelf.has(next.selection));
    const stored = h.shelf.consume(shrink.selection);
    assert.equal(stored.brief.calls.length, 2);
    assert.equal(stored.brief.bytes, shrink.body.length);
    assert.ok(nextRecord.at < shrinkRecord.ended, 'next request started before shrink finished');
  } finally {
    releaseShrink?.();
    await closeMock(mock.server);
  }
});

test('real HTTP: over-length trusted header aborts the transfer and journal records aborted', async () => {
  const big = makeDoc('big', 'rev-big', 1, 100);
  const routes = new Map([
    ['big/day', { doc: big, headerLength: 99999 }],
  ]);
  const mock = await startMockServer(routes);
  try {
    const h = httpHarness(mock.port, { limit: 1000, lanes: 2 });
    const summary = await h.round.run([big.selection], { kind: 'round' });
    assert.equal(summary.stopped, 1, JSON.stringify(summary));
    assert.equal(h.shelf.has(big.selection), false);
    assert.equal(h.meter.snapshot().paid, 0);
    const rows = h.journal.snapshot();
    assert.equal(rows.length, 1);
    assert.equal(rows[0].outcome, 'aborted');
  } finally {
    await closeMock(mock.server);
  }
});

test('real HTTP: missing length keeps estimate and unaffordable extra chunks stop the stream', async () => {
  const none = makeDoc('none', 'rev-none', 8, 200);
  assert.ok(none.body.length > 400);
  const routes = new Map([
    ['none/day', { doc: none, headerLength: 'none', chunkSize: 64, delay: 8 }],
  ]);
  const mock = await startMockServer(routes);
  try {
    const h = httpHarness(mock.port, { limit: 400, lanes: 1 });
    const summary = await h.round.run([none.selection], { kind: 'round' });
    assert.equal(summary.stopped, 1, JSON.stringify(summary));
    assert.equal(h.shelf.has(none.selection), false);
    assert.ok(h.meter.snapshot().paid >= 400);
    assert.equal(h.journal.snapshot()[0].outcome, 'aborted');
  } finally {
    await closeMock(mock.server);
  }
});

test('real HTTP: revision mismatch in the header is not trusted and no retention happens', async () => {
  const wrong = makeDoc('wrong', 'rev-ok', 1);
  const routes = new Map([
    ['wrong/day', { doc: wrong, revision: 'rev-OTHER' }],
  ]);
  const mock = await startMockServer(routes);
  try {
    const h = httpHarness(mock.port, { limit: 10000, lanes: 2 });
    const summary = await h.round.run([wrong.selection], { kind: 'round' });
    assert.equal(summary.lost, 1, JSON.stringify(summary));
    assert.match(summary.outcomes[0].reason, /no longer matches this issue/);
    assert.equal(h.shelf.has(wrong.selection), false);
    assert.equal(h.journal.snapshot()[0].outcome, 'failed');
  } finally {
    await closeMock(mock.server);
  }
});
