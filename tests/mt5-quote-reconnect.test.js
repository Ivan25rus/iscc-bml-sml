const test = require('node:test');
const assert = require('node:assert/strict');
const {once} = require('node:events');
const {execFileSync} = require('node:child_process');
const {performance} = require('node:perf_hooks');
const fs = require('node:fs');
const https = require('node:https');
const os = require('node:os');
const path = require('node:path');
const {MT5VPSAdapter} = require('../payload/src/app/services/mt5-vps/client');
const {createQuoteBacklogDetector} = require('../payload/src/app/services/mt5-vps/quoteContinuity');

const config = {
  enabled: true, token: 'validation-only', account: 900000002, server: 'fixture-mt5',
  ustecSymbol: 'USTEC', spxSymbol: 'SPX500'
};

function nativeSnapshot(symbol, overrides = {}) {
  return {
    account: config.account, server: config.server, symbol,
    quote: {bid: 100, ask: 101, nativeCapturedAt: Date.now(), nativeAgeMs: 80, ...overrides}
  };
}

test('Growing delivery delays trigger early reconnect on the 02:26 timing replay', () => {
  const reconnect = createQuoteBacklogDetector();
  const sample = (receivedAt, writeToArrivalMs, arrivalGapMs, accepted = false) => ({
    receivedAt, writeToArrivalMs, arrivalGapMs, accepted, sameStream: true,
    captureGapMs: 110, processingDelayMs: 0.05
  });
  // Frame timing from 2026-11-17. Preserve the observed arrival sequence.
  const frames = [
    sample(11741, 1177.958, 1059.583, true),
    sample(13032, 1691.733, 837.470),
    sample(13286, 1498.257, 0.056, true),
    sample(18411, 3602.583, 2920.331),
    sample(20631, 4883.430, 1280.563),
    sample(23023, 5271.823, 898.729),
    sample(24284, 1438.941, 0.032, true)
  ];
  assert.equal(frames.find(reconnect), frames[4]);

  const firstGap = frames[3], nextGap = frames[4];
  for (const overrides of [{captureGapMs: 1300}, {processingDelayMs: 1200}, {writeToArrivalMs: 3450}, {sameStream: false}]) {
    const detector = createQuoteBacklogDetector();
    assert.equal(detector(firstGap), false);
    assert.equal(detector({...nextGap, ...overrides}), false);
  }
  const recovered = createQuoteBacklogDetector();
  assert.equal(recovered(firstGap), false);
  assert.equal(recovered({...frames[6], receivedAt: firstGap.receivedAt + 300}), false);
  assert.equal(recovered(nextGap), false);
});

test('Only a fresh native Bid/Ask can accelerate one retry per interruption', async t => {
  const adapter = new MT5VPSAdapter(config);
  t.after(() => adapter.close());
  const schedule = () => {
    adapter.streamTimer = setTimeout(() => assert.fail('Unexpected timer expiry'), 60_000);
    adapter.streamTimer.unref();
    return adapter.streamTimer;
  };
  const pending = schedule();
  let attempts = 0, reply;
  adapter.request = async () => reply;
  adapter.ensureQuoteStream = () => {
    if (!adapter.streamTimer && !adapter.closed) attempts++;
  };
  for (const value of [
    {...nativeSnapshot('USTEC'), account: 900000001},
    {...nativeSnapshot('USTEC'), server: 'other-server'},
    nativeSnapshot('SPX500'),
    nativeSnapshot('USTEC', {ask: 99}),
    nativeSnapshot('USTEC', {nativeCapturedAt: undefined}),
    nativeSnapshot('USTEC', {nativeAgeMs: undefined}),
    nativeSnapshot('USTEC', {nativeCapturedAt: Date.now() - 2500}),
    nativeSnapshot('USTEC', {nativeCapturedAt: Date.now() + 2500}),
    nativeSnapshot('USTEC', {nativeAgeMs: 1800}),
    nativeSnapshot('USTEC', {nativeAgeMs: -500}),
    nativeSnapshot('USTEC', {nativeCapturedAt: Date.now() - 1100, nativeAgeMs: 700}),
  ]) {
    reply = value;
    assert.equal(await adapter.snapshot('USTEC'), value);
    assert.equal(adapter.streamTimer, pending);
    assert.equal(attempts, 0);
  }

  reply = nativeSnapshot('USTEC');
  await adapter.snapshot('USTEC');
  assert.equal(adapter.streamTimer, null);
  assert.equal(attempts, 1);

  // The accelerated attempt failed before producing any live frame.
  const next = schedule();
  reply = nativeSnapshot('USTEC');
  await adapter.snapshot('USTEC');
  assert.equal(adapter.streamTimer, next);
  assert.equal(attempts, 1);
});

test('Dedicated SSH is exclusive to streaming and falls back on a failed dial', async t => {
  const adapter = new MT5VPSAdapter({...config, endpoint:'https://fixture.invalid:9443',
    connectAddress:'127.0.0.1', caFile:__filename, clientCertFile:__filename, clientKey:'validation-only'});
  t.after(()=>adapter.close());
  adapter.splitQuotes=true;
  const calls=[];
  t.mock.method(https,'request',(url,options)=>{
    calls.push([options.method,url.pathname,url.port,options.servername]);
    if(url.pathname!=='/quotes') throw Error('mock only');
    return Object.assign(new (require('events').EventEmitter)(),{end(){},destroy(){}});
  });
  adapter.ensureQuoteStream();
  adapter.streamRequest.emit('close');
  clearTimeout(adapter.streamTimer);
  adapter.streamTimer=null;
  adapter.ensureQuoteStream();
  await assert.rejects(adapter.request('/fixture',{test:true},{execution:true}),/mock only/);
  await assert.rejects(adapter.request('/snapshot'),/mock only/);
  assert.deepEqual(calls,[
    ['GET','/quotes','19446','fixture.invalid'],
    ['GET','/quotes','9443','fixture.invalid'],
    ['POST','/fixture','9443','fixture.invalid'],
    ['GET','/snapshot','9443','fixture.invalid']
  ]);
  adapter.close();
  adapter.streamRequest.emit('close');
});

test('A real local TLS interruption recovers on the first fresh snapshot without waiting for the scheduled retry', {timeout: 12_000}, async t => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'iscc-quote-reconnect-'));
  const key = path.join(directory, 'key.pem'), cert = path.join(directory, 'cert.pem');
  execFileSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes',
    '-keyout', key, '-out', cert, '-days', '1', '-subj', '/CN=127.0.0.1',
    '-addext', 'subjectAltName=IP:127.0.0.1'], {stdio: 'ignore'});
  const requests = [];
  const sockets = new Set();
  let offline = false, streamSocket, adapter;
  const server = https.createServer({key: fs.readFileSync(key), cert: fs.readFileSync(cert)}, (req, res) => {
    const url = new URL(req.url, 'https://127.0.0.1');
    requests.push({method: req.method, pathname: url.pathname});
    if (req.method !== 'GET' || req.headers.authorization !== 'Bearer validation-only') {
      res.writeHead(403).end();
      return;
    }
    if (offline) {
      res.destroy();
      return;
    }
    if (url.pathname === '/quotes') {
      streamSocket = res.socket;
      const frame = {
        account: config.account, server: config.server, capturedAt: Date.now(),
        snapshots: {USTEC: nativeSnapshot('USTEC'), SPX500: nativeSnapshot('SPX500')}
      };
      res.writeHead(200, {'content-type': 'application/x-ndjson'});
      res.write(JSON.stringify(frame) + '\n');
      return;
    }
    if (url.pathname === '/snapshot') {
      res.writeHead(200, {'content-type': 'application/json'});
      res.end(JSON.stringify(nativeSnapshot(url.searchParams.get('symbol'))));
      return;
    }
    res.writeHead(404).end();
  });
  t.after(() => {
    adapter?.close();
    for (const socket of sockets) socket.destroy();
    server.close();
    fs.rmSync(directory, {recursive: true, force: true});
  });
  server.on('connection', socket => {
    sockets.add(socket);
    socket.once('close', () => sockets.delete(socket));
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  adapter = new MT5VPSAdapter({...config, caFile: cert, endpoint: 'https://127.0.0.1:' + server.address().port});
  const first = once(adapter.eventBus, 'quote:updated');
  adapter.ensureQuoteStream();
  await first;

  offline = true;
  const severalFailures = new Promise(resolve => {
    const onStatus = row => {
      if (row.event === 'disconnected' && row.disconnects === 4) {
        adapter.eventBus.off('quote:stream-status', onStatus);
        resolve();
      }
    };
    adapter.on('quote:stream-status', onStatus);
  });
  streamSocket.destroy();
  await severalFailures;
  await assert.rejects(adapter.getQuote('USTEC'));
  assert.ok(adapter.streamTimer);
  assert.equal(adapter.streamFailures, 4);
  assert.equal(adapter.snapshots.size, 0);

  const backoff = adapter.streamTimer;
  const previousAttempts = adapter.streamDiagnostics.attempts;
  const restoreAt = performance.now();
  let triggeredAt = null;
  adapter.on('quote:stream-status', row => {
    if (row.event === 'reconnecting' && row.reason === 'fresh-snapshot') triggeredAt = performance.now();
  });
  const firstRecoveredFrame = once(adapter.eventBus, 'quote:updated').then(() => performance.now());
  offline = false;
  const prices = await Promise.all([adapter.getQuote('USTEC'), adapter.getQuote('SPX')]);
  const skippedWait = adapter.streamTimer !== backoff;
  const arrivedAt = await firstRecoveredFrame;
  t.diagnostic('Route restored to first stream frame: ' + (arrivedAt - restoreAt).toFixed(1) +
    ' ms; fresh snapshot to frame: ' + (triggeredAt === null ? 'no accelerated attempt' : (arrivedAt - triggeredAt).toFixed(1) + ' ms'));
  assert.ok(skippedWait, 'fresh Bid/Ask cancels the pending 2-second retry before the frame arrives');
  assert.ok(Number.isFinite(triggeredAt), 'the first live fallback triggered the reconnect');
  assert.equal(adapter.streamDiagnostics.attempts, previousAttempts + 1, 'two concurrent symbols start one stream');
  assert.deepEqual(prices.map(quote => [quote.bid, quote.ask]), [[100, 101], [100, 101]]);
  assert.equal(adapter.streamSnapshotRetryUsed, false, 'a live frame permits acceleration on the next interruption');
  assert.ok(requests.every(row => row.method === 'GET' && ['/quotes', '/snapshot'].includes(row.pathname)));
});
