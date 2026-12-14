function installMainHistoryRecovery(page = window, id = '') {
  if (!/^[A-Za-z0-9_-]+$/.test(id)) return false;
  const layout = '/chart/' + id;
  const key = '__isccMainHistoryRecovery';
  const cooldownKey = 'iscc:main-history-recovery:last-reload';
  const observationWindowMs = 10 * 60 * 1000;
  const cooldownMs = 30 * 60 * 1000;
  const slowMs = 2200;
  const tooLateMs = 15000;
  const hiddenGraceMs = 2000;
  const onMain = () => page.location?.protocol === 'https:'
    && ['tradingview.com', 'ru.tradingview.com', 'www.tradingview.com'].includes(page.location.hostname)
    && [layout, layout + '/'].includes(page.location.pathname);
  if (!onMain()) return false;

  const collection = page._exposed_chartWidgetCollection;
  const widgets = collection?.getAll?.() ?? [];
  const intervals = widgets.map(widget => widget.getResolution?.()).sort().join(',');
  if (intervals !== '1,5,60' || collection._symbolLock?.value?.() !== true) return false;
  const series = widgets.map(widget => widget.model?.()?.mainSeries?.());
  const existing = page[key];
  if (existing?.matches?.(collection, series)) {
    existing.checkHidden();
    return true;
  }
  existing?.close?.();
  const canListen = event => typeof event?.subscribe === 'function' && typeof event.unsubscribe === 'function';
  const bindings = series.map(item => ({
    symbol: item?.symbolChanged?.(),
    completed: item?.dataEvents?.()?.completed?.(),
    failed: item?.dataEvents?.()?.seriesError?.(),
  }));
  if (bindings.some(binding => !Object.values(binding).every(canListen))) return false;

  const now = () => page.performance.now();
  const symbols = bindings.map(binding => binding.symbol.value());
  const cleanup = [];
  let load, lastSlowAt, armedAt, timer, lastLoadMs = null, completedLoads = 0, closed = false;
  const hidden = () => page.document.visibilityState === 'hidden' && !page.document.hasFocus();
  const cooldownElapsed = () => {
    try {
      const last = Number(page.sessionStorage.getItem(cooldownKey) ?? 0);
      return Number.isFinite(last) && Date.now() - last >= cooldownMs;
    } catch { return false; }
  };
  const safeToReload = () => {
    if (closed || armedAt === undefined || now() - armedAt > observationWindowMs || !hidden()
        || !onMain() || page._exposed_chartWidgetCollection !== collection || page.navigator.onLine === false
        || collection._symbolLock?.value?.() !== true || page.TradingViewApi?.shouldBeSaved?.() !== false) return false;
    const current = collection.getAll();
    return current.length === widgets.length && widgets.every((widget, index) => {
      if (current[index] !== widget || widget.model?.()?.mainSeries?.() !== series[index] || widget.isReady?.() !== true
          || series[index].isLoading?.() !== false) return false;
      const sync = widget.lineToolsSynchronizer?.();
      const socket = widget.chartSession?.()?.chartApi?.()?._wsBackendConnection?._socket?.transport?._socket;
      return socket?.readyState === 1 && sync?.hasChanges?.()?.value?.() === false
        && sync?.hasPendingSaveRequests?.() === false && sync?.hasPendingLoadRequests?.() === false;
    });
  };
  function tryReload() {
    timer = undefined;
    try {
      if (!safeToReload() || !cooldownElapsed()) return;
      // Session storage is scoped to this tab and survives its reload.
      page.sessionStorage.setItem(cooldownKey, String(Date.now()));
      armedAt = undefined;
      page.location.reload();
    } catch { /* Leave the live chart alone when safety checks are unavailable. */ }
  }
  function checkHidden() {
    if (!closed && timer === undefined && armedAt !== undefined && now() - armedAt <= observationWindowMs
        && hidden() && cooldownElapsed()) timer = page.setTimeout(tryReload, hiddenGraceMs);
  }
  function visibilityChanged() {
    if (hidden()) checkHidden();
    else if (timer !== undefined) { page.clearTimeout(timer); timer = undefined; }
  }
  function switched(index) {
    const symbol = bindings[index].symbol.value();
    if (symbol === symbols[index]) return;
    symbols[index] = symbol;
    if (page.document.visibilityState !== 'visible' || !symbol) { load = undefined; return; }
    if (load?.symbol !== symbol || now() - load.started > tooLateMs) {
      load = { symbol, started: now(), startedPanes: new Set(), completedPanes: new Set() };
    }
    load.startedPanes.add(index);
    load.completedPanes.delete(index);
  }
  function completed(index) {
    if (!load?.startedPanes.has(index) || symbols[index] !== load.symbol) return;
    load.completedPanes.add(index);
    if (load.completedPanes.size !== widgets.length) return;
    const at = now(), elapsed = at - load.started;
    load = undefined;
    if (elapsed > tooLateMs) return;
    lastLoadMs = Math.round(elapsed);
    completedLoads++;
    if (elapsed < slowMs) return;
    if (lastSlowAt !== undefined && at - lastSlowAt <= observationWindowMs) {
      armedAt = at;
      checkHidden();
    }
    lastSlowAt = at;
  }
  const state = {
    matches(candidate, current) {
      return !closed && candidate === collection && current.every((item, index) => item === series[index]);
    },
    checkHidden,
    status: () => ({ completedLoads, lastLoadMs, armed: armedAt !== undefined && now() - armedAt <= observationWindowMs }),
    close() {
      closed = true;
      if (timer !== undefined) page.clearTimeout(timer);
      for (const unsubscribe of cleanup) unsubscribe();
      if (page[key] === state) delete page[key];
    },
  };
  function listen(event, handler) {
    event.subscribe(state, handler);
    cleanup.push(() => event.unsubscribe(state, handler));
  }
  try {
    bindings.forEach((binding, index) => {
      listen(binding.symbol, () => switched(index));
      listen(binding.completed, () => completed(index));
      listen(binding.failed, () => { if (load?.startedPanes.has(index)) load = undefined; });
    });
    page.document.addEventListener('visibilitychange', visibilityChanged);
    cleanup.push(() => page.document.removeEventListener('visibilitychange', visibilityChanged));
    page.addEventListener('pagehide', state.close, { once: true });
    cleanup.push(() => page.removeEventListener('pagehide', state.close));
  } catch {
    state.close();
    return false;
  }
  page[key] = state;
  return true;
}

module.exports = { installMainHistoryRecovery };
