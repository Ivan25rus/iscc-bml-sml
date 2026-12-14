const test = require('node:test');
const assert = require('node:assert/strict');
const installMainHistoryRecovery = page => install(page, 'demoLayout');
const { installMainHistoryRecovery: install } = require('../module/main-history-recovery');

function event() {
  const listeners = new Set();
  return {
    subscribe(_, handler) { listeners.add(handler); },
    unsubscribe(_, handler) { listeners.delete(handler); },
    emit() { for (const handler of listeners) handler(); },
    size: () => listeners.size,
  };
}

function fixture(path = '/chart/demoLayout/', storage = new Map()) {
  const nativeDocument = new EventTarget();
  const page = Object.assign(new EventTarget(), {
    document: Object.assign(nativeDocument, { visibilityState: 'visible', hasFocus: () => focused }),
    location: { protocol: 'https:', hostname: 'ru.tradingview.com', pathname: path, reload() { reloads++; } },
    navigator: { onLine: true },
    performance: { now: () => time },
    sessionStorage: { getItem: key => storage.get(key), setItem: (key, value) => storage.set(key, value) },
    TradingViewApi: { shouldBeSaved: () => dirty },
    setTimeout(fn, delay) {
      const id = ++nextTimer;
      timers.set(id, { fn, at: time + delay });
      return id;
    },
    clearTimeout(id) { timers.delete(id); },
  });
  let time = 0, reloads = 0, nextTimer = 0, dirty = false, drawing = false, focused = false;
  const timers = new Map();
  const transport = { _socket: { readyState: 1 } };
  const panes = ['1', '5', '60'].map(interval => {
    let symbol = 'CAPITALCOM:NAS100';
    const changed = { ...event(), value: () => symbol };
    const completed = event(), failed = event();
    const series = { isLoading: () => false, symbolChanged: () => changed,
      dataEvents: () => ({ completed: () => completed, seriesError: () => failed }) };
    return {
      changed, completed, failed,
      switch(next) { symbol = next; changed.emit(); },
      getResolution: () => interval, model: () => ({ mainSeries: () => series }),
      isReady: () => true,
      lineToolsSynchronizer: () => ({ hasChanges: () => ({ value: () => drawing }),
        hasPendingLoadRequests: () => false, hasPendingSaveRequests: () => drawing }),
      chartSession: () => ({ chartApi: () => ({ _wsBackendConnection: { _socket: { transport } } }) }),
    };
  });
  page._exposed_chartWidgetCollection = { getAll: () => panes, _symbolLock: { value: () => true } };
  function advance(ms) {
    time += ms;
    for (const [id, timer] of timers) if (timer.at <= time) { timers.delete(id); timer.fn(); }
  }
  function select(symbol) { for (const pane of panes) pane.switch(symbol); }
  function complete() { for (const pane of panes) pane.completed.emit(); }
  return {
    page, panes, storage, advance, select, complete, count: () => reloads,
    load(symbol, ms) { select(symbol); advance(ms); complete(); },
    show(shown) {
      page.document.visibilityState = shown ? 'visible' : 'hidden';
      page.document.dispatchEvent(new Event('visibilitychange'));
    },
    busy(state) { dirty = state; },
    edit(state) { drawing = state; },
    focus(state) { focused = state; },
  };
}

function arm(f) {
  f.load('SPREADEX:SPX', 2800);
  f.load('CAPITALCOM:NAS100', 3800);
}

test('repeated slow loads recover only in the background, once across documents', () => {
  const f = fixture();
  assert.equal(installMainHistoryRecovery(f.page), true);
  arm(f);
  assert.deepEqual(f.page.__isccMainHistoryRecovery.status(), { completedLoads: 2, lastLoadMs: 3800, armed: true });
  f.advance(3000);
  assert.equal(f.count(), 0);
  f.show(false);
  f.advance(1999);
  assert.equal(f.count(), 0);
  f.show(true);
  f.advance(3000);
  assert.equal(f.count(), 0);
  f.show(false);
  f.advance(2000);
  assert.equal(f.count(), 1);
  const next = fixture('/chart/demoLayout/', f.storage);
  installMainHistoryRecovery(next.page);
  arm(next);
  next.show(false);
  next.advance(5000);
  assert.equal(next.count(), 0);
});

test('recovery waits for pending layout edits and drawings to settle', () => {
  const f = fixture();
  installMainHistoryRecovery(f.page);
  arm(f);
  f.busy(true);
  f.show(false);
  f.advance(2000);
  assert.equal(f.count(), 0);
  f.busy(false);
  f.edit(true);
  installMainHistoryRecovery(f.page);
  f.advance(2000);
  assert.equal(f.count(), 0);
  f.edit(false);
  f.focus(true);
  installMainHistoryRecovery(f.page);
  f.advance(2000);
  assert.equal(f.count(), 0);
  f.focus(false);
  installMainHistoryRecovery(f.page);
  f.advance(2000);
  assert.equal(f.count(), 1);
});

test('isolated slow loads and failed or superseded switches do not trigger recovery', () => {
  const f = fixture();
  installMainHistoryRecovery(f.page);
  f.load('SPREADEX:SPX', 3000);
  f.select('CAPITALCOM:NAS100');
  f.panes[0].failed.emit();
  f.advance(3000);
  f.complete();
  f.select('SPREADEX:SPX');
  f.advance(2800);
  f.panes[0].completed.emit();
  f.load('OANDA:XAUUSD', 360);
  f.show(false);
  f.advance(5000);
  assert.equal(f.count(), 0);
  assert.equal(f.page.__isccMainHistoryRecovery.status().completedLoads, 2);
});

test('only the main layout subscribes and installing again is idempotent', () => {
  const other = fixture('/chart/another/');
  assert.equal(installMainHistoryRecovery(other.page), false);
  assert.equal(other.panes[0].changed.size(), 0);
  const f = fixture();
  installMainHistoryRecovery(f.page);
  installMainHistoryRecovery(f.page);
  assert.equal(f.panes[0].changed.size(), 1);
  f.page.dispatchEvent(new Event('pagehide'));
  assert.equal(f.panes[0].changed.size(), 0);
});
