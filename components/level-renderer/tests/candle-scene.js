const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const { snapshotCandlePage, candleWindowReader } = require('../module/page');

const TIME = 1791981720;

function makeCandleScene({ panels = 4, barsPerPanel = 10000, linesPerPanel = 8, interval = '1',
  pointInterval = interval, firstIndex = 0, positions, seconds = 60 } = {}) {
  const calls = { bars: 0, states: 0, series: 0 }, models = [];
  for (let panel = 0; panel < panels; panel++) {
    const data = { symbol: 'CAPITALCOM:NAS100', interval, first: firstIndex, last: firstIndex + barsPerPanel - 1,
      missing: new Set(), overrides: new Map(), ends: new Map(), sources: [] };
    const bar = index => data.overrides.get(index) || [TIME + (index - data.first) * seconds, 30000, 30001 + (index - data.first) / 1000, 29999, 30000];
    for (let line = 0; line < linesPerPanel; line++) {
      const index = positions?.[line] ?? Math.min(barsPerPanel - 1, 100 + line * 997);
      const value = bar(data.first + index);
      const source = { id: 'line-' + panel + '-' + line, version: 123,
        state: { type: 'LineToolHorzLine', points: [{ time_t: value[0], interval: pointInterval, offset: 0, price: value[2] }],
          state: { symbol: data.symbol, linecolor: '#2962ff', text: '' } } };
      data.sources.push(source);
    }
    const main = { symbol: () => data.symbol, interval: () => data.interval, isLoading: () => !!data.loading,
      symbolInfo: () => ({ timezone: 'UTC', session: '24x7' }),
      bars: () => { calls.series++; return { firstIndex: () => data.first, lastIndex: () => data.last,
        valueAt: index => { calls.bars++; return data.missing.has(index) || index < data.first || index > data.last ? undefined : bar(index); } }; }
    };
    const model = { mainSeries: () => main, dataSources: () => data.sources.map(source => ({
      id: () => source.id, serverUpdateTime: () => source.version,
      state: () => { calls.states++; return source.state; }
    })).concat([{ serverUpdateTime: () => 0, state: () => { throw Error('Unsaved sources must not be read'); } },
      { state: () => { throw Error('Studies must not be read'); } }]) };
    models.push({ data, model, main });
  }
  const widgets = models.map(({ model }) => ({ model: () => model }));
  class Session { constructor(timezone) { this.timezone = timezone; } }
  const apis = models.map(({ data }, index) => {
    class Intraday {
      constructor(periodSec = seconds, session = new Session('UTC')) { this._periodSec = periodSec; this._session = session; }
      moveTo(time) { this.time = time; }
      indexOfBar() { return 0; }
      startOfBar() { return this.time; }
      endOfBar() { return (data.ends.get(this.time / 1000) ?? (this.time / 1000 + this._periodSec)) * 1000; }
    }
    const base = new Intraday();
    return { _chartWidget: widgets[index], _prepareEndOfPeriodArgs: () => ({ barBuilder: base }) };
  });
  const window = { _exposed_chartWidgetCollection: { getAll: () => widgets }, TradingViewApi: { chart: index => apis[index] } };
  const context = vm.createContext({ window, Date, Math, console });
  const run = vm.runInContext('(' + snapshotCandlePage.toString() + ')', context);
  const collect = options => run(candleWindowReader, { selective: true, ...options });
  return { window, context, models, calls, collect, reset() { for (const key of Object.keys(calls)) calls[key] = 0; } };
}

module.exports={makeCandleScene};
