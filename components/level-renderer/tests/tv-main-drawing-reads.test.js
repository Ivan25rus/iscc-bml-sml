const assert = require('node:assert/strict');
const test = require('node:test');
const installMainDrawingReads = page => install(page, 'demoLayout');
const { installMainDrawingReads: install } = require('../module/main-drawing-reads');

const layout = 'demoLayout';
const readOptions = { credentials: 'include' };

function drawingUrl(symbol = 'SPREADEX:SPX', token = 'fixture') {
  const url = new URL('https://charts-storage.tradingview.com/charts-storage/get/user/sources');
  url.searchParams.set('layout_id', layout);
  url.searchParams.set('symbol', symbol);
  url.searchParams.set('jwt', token);
  return url;
}

function fixture() {
  const pending = [], mutations = [];
  let now = 0;
  function defer(queue, args) {
    return new Promise((resolve, reject) => queue.push({ args, resolve, reject }));
  }
  const storage = Object.create({
    _fetchData(...args) { return defer(pending, args); },
    saveLineToolsAndGroups(...args) { return defer(mutations, args); },
    removeLineTools(...args) { return defer(mutations, args); }
  });
  const widget = { lineToolsSynchronizer: () => ({ _options: { chartStorage: async () => storage } }) };
  const page = {
    location: new URL(`https://ru.tradingview.com/chart/${layout}/`),
    structuredClone, URL, performance: { now: () => now },
    _exposed_chartWidgetCollection: { getAll: () => [widget, widget, widget] }
  };
  return {
    page, storage, pending, mutations, advance: delta => { now += delta; },
    read: (pane = 'one', url = drawingUrl(), options = readOptions, kind = 'mainSeriesLineTools') => storage._fetchData(
      `ChartStorage.Load.GettingResponse.${layout}.${pane}.${kind}.1`, url, options),
    close: () => page.__isccMainDrawingReads?.close()
  };
}

test('same signed read shares a flight and each pane gets independent drawing data', async () => {
  const f = fixture();
  assert.equal(await installMainDrawingReads(f.page), true);
  const first = f.read();
  const second = f.read('two');
  const third = f.read('three');
  assert.equal(f.pending.length, 1);
  f.pending[0].resolve([{ levels: [{ price: 7368 }] }, 'request-id']);
  (await first)[0].levels[0].price = 1;
  const secondResult = await second;
  const thirdResult = await third;
  assert.equal(secondResult[0].levels[0].price, 7368);
  secondResult[0].levels.pop();
  assert.deepEqual(thirdResult, [{ levels: [{ price: 7368 }] }, 'request-id']);

  const fresh = f.read();
  assert.equal(f.pending.length, 2);
  f.pending[1].resolve([{ levels: [{ price: 7370 }] }]);
  assert.deepEqual(await fresh, [{ levels: [{ price: 7370 }] }]);
  assert.deepEqual(f.page.__isccMainDrawingReads.status(), { installed: true, started: 2, joined: 2, retried: 0, pending: 0 });
});

test('separate tickers, credentials, request options and layouts use their own reads', async () => {
  const f = fixture();
  assert.equal(await installMainDrawingReads(f.page), true);
  const results = [
    f.read(),
    f.read('two', drawingUrl('OANDA:XAUUSD')),
    f.read('two', drawingUrl('SPREADEX:SPX', 'different-fixture')),
    f.read('two', drawingUrl(), { credentials: 'include', signal: new AbortController().signal }),
    f.read('three', drawingUrl(), readOptions, 'studiesLineTools')
  ];
  f.advance(60);
  results.push(f.read('two'));
  f.page.location = new URL('https://ru.tradingview.com/chart/other/');
  results.push(f.read('three'));
  assert.equal(f.pending.length, results.length);
  f.pending.forEach(x => x.resolve([{}]));
  await Promise.all(results);
});

test('a save or deletion invalidates sharing and keeps the native write and its result', async () => {
  const f = fixture();
  await installMainDrawingReads(f.page);
  for (const operation of ['saveLineToolsAndGroups', 'removeLineTools']) {
    const offset = f.pending.length;
    const first = f.read(), shared = f.read('two');
    const mutate = f.storage[operation](layout, 'pane', 'native args');
    const nativeDuringWrite = f.read('three');
    assert.equal(f.pending.length, offset + 2);
    const write = f.mutations.at(-1);
    assert.deepEqual(write.args, [layout, 'pane', 'native args']);
    write.resolve('original result');
    assert.equal(await mutate, 'original result');
    f.pending[offset].resolve([{ older: true }]);
    f.pending[offset + 1].resolve([{ newer: true }]);
    await first;
    await nativeDuringWrite;
    assert.equal(f.pending.length, offset + 3);
    f.pending[offset + 2].resolve([{ newer: true }]);
    assert.deepEqual(await shared, [{ newer: true }]);
  }
});

test('a failed shared response falls back to the native request and uninstall restores methods', async () => {
  const f = fixture();
  const initial = f.storage._fetchData;
  await installMainDrawingReads(f.page);
  const first = assert.rejects(f.read(), /read failed/);
  const second = f.read('two');
  f.pending[0].reject(Error('read failed'));
  await first;
  assert.equal(f.pending.length, 2);
  f.pending[1].resolve([{ restored: true }]);
  assert.deepEqual(await second, [{ restored: true }]);
  f.close();
  assert.equal(f.storage._fetchData, initial);
  assert.equal(Object.hasOwn(f.storage, '_fetchData'), false);
  assert.equal(Object.hasOwn(f.storage, 'saveLineToolsAndGroups'), false);
});
