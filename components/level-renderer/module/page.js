// Use an isolated TV calendar with the instrument timezone, not the display
// timezone. No chart setting, live builder or history subscription is changed.
function candleWindowReader(api, info) {
  try {
    const base = api._prepareEndOfPeriodArgs().barBuilder;
    const prototype = base._session || base._sessionTgt;
    const session = new prototype.constructor(info.timezone, info.session, info.session_holidays, info.corrections);
    const intraday = !!base._session;
    const builder = intraday ? new base.constructor(base._periodSec, session) :
      new base.constructor(session, session, base._period, base._builder, false);
    const formatter = new Intl.DateTimeFormat('en-CA', { timeZone: info.timezone, year: 'numeric',
      month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23' });
    function calendarToUtc(wall) {
      let utc = wall;
      for (let attempt = 0; attempt < 3; attempt++) {
        const part = Object.fromEntries(formatter.formatToParts(utc).map(item => [item.type, item.value]));
        const represented = Date.UTC(+part.year, +part.month - 1, +part.day, +part.hour, +part.minute, +part.second);
        const delta = wall - represented;
        if (!delta) return utc / 1000;
        utc += delta;
      }
      throw Error('Ambiguous TV session boundary');
    }
    return time => {
      try {
        builder.moveTo(time * 1000);
        const index = builder.indexOfBar(time * 1000);
        if (index < 0 || builder.startOfBar(index) !== time * 1000) return null;
        const end = intraday ? builder.endOfBar(index) / 1000 : calendarToUtc(
          session.spec.bordersOfDailyBar(builder.currentRange().to.toCalendar(session.spec.timezoneObj())).to.getTime() + 1000);
        return Number.isSafeInteger(end) && end > time && end - time <= 32 * 86400
          && time % 60 === 0 && end % 60 === 0 ? end : null;
      } catch { return null; }
    };
  } catch { return () => null; }
}

// Read only: never change chart, drawings, history subscriptions or order cards.
function snapshotCandlePage(makeWindowReader = candleWindowReader, options = {}) {
  const symbols = new Set(Array.isArray(options.sources) ? options.sources.slice(0, 32)
    : ['CAPITALCOM:NAS100', 'SPREADEX:SPX', 'CAPITALCOM:US500']);
  const sharedSymbols = new Set(options.sharedSymbols || []);
  const collection = window._exposed_chartWidgetCollection;
  // An empty response without an acknowledgement token clears any prior
  // inventory proof while TradingView replaces its chart content.
  if (!collection?.getAll || collection._loadingContent === true)
    return options.savedOnly ? { deferredSave: true } : { sources: [], series: [] };
  const layouts = options.sourceLayouts || {}, readOnly = collection.readOnly?.() === true;
  const scoped = /^[A-Za-z0-9_-]{1,128}$/.test(options.scope || '');
  for (const symbol of symbols) {
    const selected = layouts[symbol];
    const matches = Array.isArray(selected) ? selected.includes(options.scope) : selected === options.scope;
    if ((selected && (!scoped || !matches)) || (readOnly && (!selected || !scoped))) symbols.delete(symbol);
  }
  if (readOnly && !symbols.size) return { sources: [], series: [] };
  const sources = [], series = [], panels = [], needed = new Map();
  const widgets = collection.getAll();
  const chartApi = window.TradingViewApi;
  // TradingView retains widgets from larger layouts. Only charts in the
  // current layout have valid indices and participate in drawing sync.
  const chartCount = chartApi?.chartsCount?.() ?? widgets.length;
  const inventory = /^[A-Za-z0-9_-]{1,128}$/.test(options.scope || '')
    ? { scope: options.scope, complete: chartCount > 0 && chartCount <= 16 && chartCount <= widgets.length,
      symbols: [] } : null;
  const inventories = new Map();
  const selective = options.selective === true;
  const period = value => {
    const raw = String(value || '').toUpperCase();
    const aliases = { D: 'D1', '1D': 'D1', W: 'W1', '1W': 'W1', M: 'MN1', '1M': 'MN1' };
    if (aliases[raw]) return aliases[raw];
    if (/^\d+$/.test(raw)) {
      const n = Number(raw);
      if ([1,2,3,4,5,6,10,12,15,20,30].includes(n)) return 'M' + n;
      if ([1,2,3,4,6,8,12].includes(n / 60)) return 'H' + n / 60;
    }
    return /^(?:M(?:1|2|3|4|5|6|10|12|15|20|30)|H(?:1|2|3|4|6|8|12)|D1|W1|MN1)$/.test(raw) ? raw : null;
  };
  let anchorCount = 0;
  const addAnchor = (symbol, interval, time) => {
    const tf = period(interval), stamp = Number(time);
    if (!symbols.has(symbol) || !tf || !Number.isSafeInteger(stamp) || stamp <= 0) return;
    const key = symbol + '|' + tf;
    if (!needed.has(key)) needed.set(key, new Set());
    const times = needed.get(key);
    if (!times.has(stamp) && anchorCount < 4000) { times.add(stamp); anchorCount++; }
  };
  const anchors = Array.isArray(options.anchors) ? options.anchors : [];
  for (const anchor of anchors.slice(0, 2000)) {
    if (anchor) addAnchor(anchor.symbol, anchor.interval, anchor.time);
  }
  for (const [widgetIndex, widget] of widgets.slice(0, Math.min(chartCount, 16)).entries()) {
    const model = widget.model?.(), main = model?.mainSeries?.();
    const symbol = main?.symbol?.();
    if (!symbols.has(symbol)) continue;
    if (!inventories.has(symbol)) inventories.set(symbol, { symbol, ids: new Set(), complete: true, unsafe: false,
      pendingSaveIds: new Set(), sharedIds: sharedSymbols.has(symbol) ? new Set() : null });
    const contents = inventories.get(symbol);
    const synchronizer = widget.lineToolsSynchronizer?.();
    if (options.savedOnly && (widget._inLoadingState === true || main.isLoading() || widget.isReady?.() !== true
      || synchronizer?.hasPendingSaveRequests?.() !== false
      || synchronizer?.hasPendingLoadRequests?.() !== false)) return { deferredSave: true };
    if (widget._inLoadingState === true || main.isLoading()) { contents.unsafe = true; continue; }
    if (widget.isReady?.() !== true || synchronizer?.hasPendingLoadRequests?.() !== false) contents.unsafe = true;
    if (synchronizer?.hasPendingSaveRequests?.() !== false) {
      contents.complete = false;
      // Switching symbols can strand a deletion for the previous symbol. Send
      // only its IDs for host-side classification; unknown changes still veto
      // deletion. Never bypass an in-flight save, group change or present tool.
      const pending = synchronizer?._invalidatedLineToolsAndStudyStubs;
      if (synchronizer?._pendingSaveRequestsCounter === 0 && pending instanceof Map && pending.size > 0 && pending.size <= 2000
        && synchronizer._invalidatedLineToolGroups instanceof Map && !synchronizer._invalidatedLineToolGroups.size
        && synchronizer._migratedSharedLineToolsDuplicates instanceof Set && !synchronizer._migratedSharedLineToolsDuplicates.size
        && typeof model.dataSourceForId === 'function'
        && [...pending.keys()].every(id => typeof id === 'string' && /^[A-Za-z0-9_.:-]{1,160}$/.test(id)
          && model.dataSourceForId(id) === null)) {
        for (const id of pending.keys()) contents.pendingSaveIds.add(id);
      } else contents.unsafe = true;
    }
    const interval = String(main.interval());
    panels.push({ widget, widgetIndex, main, symbol, interval });
    const dataSources = model.dataSources();
    if (dataSources.length > 4000) contents.unsafe = true;
    for (const source of dataSources.slice(0, 4000)) {
      // Saved line tools expose a server timestamp; studies have a different state API.
      if (typeof source.serverUpdateTime !== 'function') continue;
      if (source.isLoading?.()) { contents.unsafe = true; continue; }
      const version = source.serverUpdateTime();
      if (!Number.isFinite(version) || version <= 0) { contents.unsafe = true; continue; }
      const state = source.state();
      if (!['LineToolHorzLine', 'LineToolHorzRay'].includes(state?.type) || state.state?.symbol !== symbol) continue;
      const label = String(state.state.text || '').slice(0, 256);
      const hidden = state.state.visible === false;
      contents.ids.add(source.id());
      if (state.sharingMode === 2) contents.sharedIds?.add(source.id());
      sources.push([source.id(), { symbol, serverUpdateTime: version, state: {
        type: state.type, points: (state.points || []).slice(0, 1).map(point => ({
          time_t: point.time_t, interval: point.interval, offset: point.offset, price: point.price
        })), state: { linecolor: state.state.linecolor, text: label, ...(hidden ? { visible: false } : {}) }
      } }]);
      const point = state.points?.[0];
      if ((!hidden || label.startsWith('ISCC NY OR | ')) && point && Number(point.offset || 0) === 0)
        addAnchor(symbol, point.interval, point.time_t);
      if (sources.length >= 2000) { if (inventory) inventory.complete = false; break; }
    }
    if (sources.length >= 2000) break;
  }
  const sourceSignature = options.sourceOnly ? JSON.stringify([sources,
    panels.map(({ widgetIndex, symbol, interval }) => [widgetIndex, symbol, interval])]) : null;
  const fastState = options.sourceOnly && window.__isccAddonCandleSourceSnapshot;
  if (fastState && options.ack === fastState.generation + ':' + fastState.revision
    && sourceSignature === fastState.sourceSignature && !anchors.length)
    return { unchanged: true, token: options.ack };
  for (const { widget, widgetIndex, main, symbol, interval } of panels) {
    const wanted = needed.get(symbol + '|' + period(interval)) || new Set();
    const values = [], windows = [];
    if (!selective || wanted.size) {
      const bars = main.bars(), first = bars.firstIndex(), last = bars.lastIndex();
      if (Number.isSafeInteger(first) && Number.isSafeInteger(last) && last >= first) {
        const begin = Math.max(first, last - 9999);
        if (!selective) {
          for (let index = begin; index <= last; index++) {
            const value = bars.valueAt(index);
            if (Array.isArray(value) && value.slice(0, 4).every(Number.isFinite)) values.push([value[0], value[2], value[3]]);
          }
        } else {
          const read = new Map(); let byTime;
          const at = index => {
            if (!read.has(index)) {
              const raw = bars.valueAt(index);
              read.set(index, Array.isArray(raw) && raw.length >= 4 && raw.slice(0, 4).every(Number.isFinite)
                ? [raw[0], raw[2], raw[3]] : null);
            }
            return read.get(index);
          };
          const buildIndex = () => {
            if (!byTime) {
              byTime = new Map();
              for (let index = begin; index <= last; index++) {
                const row = at(index); if (row) byTime.set(row[0], row);
              }
            }
            return byTime;
          };
          const exact = stamp => {
            if (byTime) return byTime.get(stamp);
            const left = at(begin), right = at(last);
            if (!left || !right || left[0] > right[0]) return buildIndex().get(stamp);
            if (stamp < left[0] || stamp > right[0]) return null;
            let lo = begin, hi = last, found;
            while (lo <= hi) {
              const middle = lo + Math.floor((hi - lo) / 2), row = at(middle);
              if (!row) return buildIndex().get(stamp);
              if (row[0] <= stamp) { if (row[0] === stamp) found = row; lo = middle + 1; }
              else hi = middle - 1;
            }
            return found || buildIndex().get(stamp);
          };
          if (wanted.size > 32 && wanted.size * 16 >= last - begin + 1) buildIndex();
          for (const stamp of wanted) { const row = exact(stamp); if (row) values.push(row); }
          values.sort((a, b) => a[0] - b[0]);
        }
      }
    }
    series.push({ event: 'candle_bars', symbol, interval, bars: values, windows });
    const api = wanted.size && chartApi?.chart?.(widgetIndex);
    if (api?._chartWidget === widget) {
      const readEnd = makeWindowReader(api, main.symbolInfo());
      const byTime = selective ? new Map(values.map(value => [value[0], value])) : null;
      // Pending local records precede saved chart points. Preserve that order
      // within the existing 2000-window receive limit after a large local edit.
      const windowRows = selective ? [...wanted].map(time => byTime.get(time)).filter(Boolean).slice(0, 2000) : values;
      for (const value of windowRows) if (wanted.has(value[0])) {
        const end = readEnd(value[0]);
        if (end) windows.push([value[0], end]);
      }
    }
  }
  const snapshot = { sources, series };
  if (options.sourceOnly) snapshot.sourceSignature = sourceSignature;
  if (inventory) {
    inventory.symbols = [...inventories.values()].map(value => ({ symbol: value.symbol, ids: [...value.ids],
      complete: value.complete && !value.unsafe,
      ...(value.sharedIds && { sharedIds: [...value.sharedIds] }),
      ...(!value.unsafe && value.pendingSaveIds.size ? { pendingSaveIds: [...value.pendingSaveIds] } : {}) }));
    snapshot.inventory = inventory;
  }
  if (!selective) return snapshot;
  const signature = JSON.stringify(snapshot);
  const cacheKey = options.sourceOnly ? '__isccAddonCandleSourceSnapshot' : '__isccAddonCandleSnapshot';
  const state = window[cacheKey] ||= { generation: Date.now() + '-' + Math.random(), revision: 0, signature: '' };
  if (state.signature !== signature) { state.signature = signature; state.revision++; }
  if (options.sourceOnly) state.sourceSignature = sourceSignature;
  const token = state.generation + ':' + state.revision;
  return options.ack === token ? { unchanged: true, token } : { ...snapshot, token };
}

function reloadSharedDrawings(scope, symbols) {
  const { hostname, pathname } = window.location;
  const collection = window._exposed_chartWidgetCollection;
  const count = window.TradingViewApi?.chartsCount?.();
  if (!['tradingview.com', 'ru.tradingview.com'].includes(hostname) || pathname.split('/')[1] !== 'chart'
    || pathname.split('/')[2] !== scope || collection?._loadingContent === true || collection?.readOnly?.() === true
    || !Number.isInteger(count) || count < 1 || count > 16) return false;
  const widgets = collection?.getAll?.().slice(0, count).filter(widget => symbols.includes(widget.model?.()?.mainSeries?.()?.symbol?.()));
  if (!widgets?.length || widgets.some(widget => widget._inLoadingState === true || widget.isReady?.() !== true
    || widget.model().mainSeries().isLoading())) return false;
  const synchronizers = new Set(widgets.map(widget => widget.lineToolsSynchronizer?.()));
  if ([...synchronizers].some(sync => typeof sync?.reloadAllLineTools !== 'function'
    || sync.hasPendingSaveRequests?.() !== false || sync.hasPendingLoadRequests?.() !== false)) return false;
  // Let TradingView fetch the saved drawings. Never apply a stale tab's
  // deletion to another document or save an edit on the user's behalf.
  for (const sync of synchronizers) sync.reloadAllLineTools();
  return true;
}

async function readCandleHistory(anchor, makeWindowReader = candleWindowReader) {
  // The temporary data session shares the page's WebSocket. The caller runs
  // this only on a background chart outside the configured source layouts.
  if(!anchor || !/^[A-Z0-9_]+:[A-Z0-9_.!-]+$/.test(anchor.symbol || '')
    || !/^(?:M(?:1|2|3|4|5|6|10|12|15|20|30)|H(?:1|2|3|4|6|8|12)|D1|W1|MN1)$/.test(anchor.interval || '')
    || !Number.isSafeInteger(anchor.time) || anchor.time<=0)return null;
  const key=JSON.stringify(anchor),cache=window.__isccCandleHistoryCache ||= new Map();
  const cached=cache.get(key);
  if(cached && cached.retryAt>Date.now())return cached.series || null;
  if(window._exposed_chartWidgetCollection?._loadingContent===true)return null;
  const api=window.TradingViewApi?.chart?.(0),widget=api?._chartWidget;
  if(widget?._inLoadingState===true)return null;
  const existing=widget?.chartSession?.();
  if(!existing?.chartApi || !existing?.wireFormat || !api?._prepareEndOfPeriodArgs)return null;
  function remember(series){
    cache.set(key,{retryAt:Date.now()+(series ? 60000 : 30000),series});
    while(cache.size>256)cache.delete(cache.keys().next().value);
    return series;
  }
  const resolution=anchor.interval==='MN1' ? '1M' : anchor.interval==='D1' ? '1D'
    : anchor.interval==='W1' ? '1W' : anchor.interval[0]==='H' ? String(Number(anchor.interval.slice(1))*60) : anchor.interval.slice(1);
  let session,timer,info;
  try {
    session=new existing.constructor(existing.chartApi(),existing.wireFormat(),true);
    const plots=await new Promise((resolve,reject)=>{
      timer=setTimeout(()=>reject(Error('История исходной свечи пока недоступна')),5000);
      session.connect();
      session.resolveSymbol('symbol_1',anchor.symbol,message=>{
        if(message.method==='symbol_resolved')info=message.params?.[1];
        if(message.method==='symbol_error')reject(Error('Не подтверждён инструмент исходной свечи'));
      });
      session.createSeries('sds_1','s1','symbol_1',resolution,4,
        {type:'time-range',from:anchor.time,to:anchor.time+1},message=>{
          if(message.method==='data_update')resolve(message.params?.plots);
          if(message.method==='series_error')reject(Error('История исходной свечи отклонена TradingView'));
        });
    });
    if(!Array.isArray(plots) || !info?.timezone || !info.session)return remember(null);
    const value=plots.find(row=>Array.isArray(row?.value) && row.value.length>=4 && row.value[0]===anchor.time
      && row.value.slice(0,4).every(Number.isFinite))?.value;
    if(!value)return remember(null);
    const isolated={_chartWidget:{model:()=>({model:()=>({timezone:()=>info.timezone,
      mainSeries:()=>({symbolInfo:()=>info,interval:()=>resolution})})})}};
    const calendarApi={_prepareEndOfPeriodArgs:()=>api._prepareEndOfPeriodArgs.call(isolated)};
    const end=makeWindowReader(calendarApi,info)(anchor.time);
    const series={event:'candle_bars',symbol:anchor.symbol,interval:anchor.interval,
      bars:[[value[0],value[2],value[3]]],windows:end ? [[anchor.time,end]] : []};
    return remember(series);
  } catch {
    return remember(null);
  } finally {clearTimeout(timer);session?.destroy();}
}

async function readHistoryFromBackground(charts, pinned, layoutOf, evaluate, anchor, expression, signal) {
  for (const target of charts) {
    if (signal.aborted || pinned.has(layoutOf(target))) continue;
    const result = await evaluate(target.webSocketDebuggerUrl, `(async () => {
      if (document.visibilityState !== 'hidden') return { skipped: true };
      return { series: await (${expression})(${JSON.stringify(anchor)}) };
    })()`, { signal });
    if (!result?.skipped) return result?.series ?? null;
  }
  return null;
}

function mergeLayoutInventories(scope, inventories) {
  const symbols = new Map();
  for (const inventory of inventories) {
    if (inventory?.scope !== scope || inventory.complete !== true || !Array.isArray(inventory.symbols)) {
      return { scope, complete: false, symbols: [] };
    }
    for (const entry of inventory.symbols) {
      const merged = symbols.get(entry.symbol) || { symbol: entry.symbol, ids: new Set(),
        complete: true, unsafe: false, pendingSaveIds: new Set() };
      for (const id of entry.ids) merged.ids.add(id);
      if (entry.complete !== true) {
        merged.complete = false;
        if (entry.pendingSaveIds?.length) {
          for (const id of entry.pendingSaveIds) merged.pendingSaveIds.add(id);
        } else merged.unsafe = true;
      }
      symbols.set(entry.symbol, merged);
    }
  }
  return { scope, complete: true, symbols: [...symbols.values()].map(entry => ({
    symbol: entry.symbol, ids: [...entry.ids], complete: entry.complete,
    ...(!entry.unsafe && entry.pendingSaveIds.size ? { pendingSaveIds: [...entry.pendingSaveIds] } : {})
  })) };
}

module.exports = { snapshotCandlePage, candleWindowReader, readCandleHistory, readHistoryFromBackground, mergeLayoutInventories };
