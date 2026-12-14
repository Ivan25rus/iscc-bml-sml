function installMainDrawingReads(page = window, id = '') {
  if (!/^[A-Za-z0-9_-]+$/.test(id)) return false;
  const layout = '' + id;
  const key = '__isccMainDrawingReads';
  const onMainLayout = () => page.location?.protocol === 'https:'
    && ['tradingview.com', 'ru.tradingview.com', 'www.tradingview.com'].includes(page.location.hostname)
    && [`/chart/${layout}`, `/chart/${layout}/`].includes(page.location.pathname);
  if (!onMainLayout() || typeof page.structuredClone !== 'function') return Promise.resolve(false);
  if (page[key]) return page[key].ready;

  const inFlight = new Map();
  const undo = [];
  const counters = { started: 0, joined: 0, retried: 0 };
  let closed = false, installed = false, writes = 0, writeRevision = 0;
  const state = {
    status: () => ({ installed, ...counters, pending: inFlight.size }),
    close() {
      closed = true;
      installed = false;
      inFlight.clear();
      for (const restore of undo.reverse()) restore();
      if (page[key] === state) delete page[key];
    }
  };
  page[key] = state;

  function wrap(storage, name, build) {
    const descriptor = Object.getOwnPropertyDescriptor(storage, name);
    const original = storage[name];
    const method = build(original);
    Object.defineProperty(storage, name, { value: method, writable: true, configurable: true });
    undo.push(() => {
      if (storage[name] !== method) return;
      if (descriptor) Object.defineProperty(storage, name, descriptor);
      else delete storage[name];
    });
  }

  function requestKey(label, url, options) {
    // Match only the native request shape we verified. A different URL,
    // including a different credential, is a different request.
    if (typeof label !== 'string' || !label.startsWith(`ChartStorage.Load.GettingResponse.${layout}.`)
        || !label.includes('.mainSeriesLineTools.') || !(url instanceof page.URL)
        || url.origin !== 'https://charts-storage.tradingview.com' || url.username || url.password
        || !['/charts-storage/get/user/sources', `/charts-storage/get/layout/${layout}/sources`].includes(url.pathname)
        || url.searchParams.get('layout_id') !== layout || !url.searchParams.get('symbol') || !url.searchParams.get('jwt')
        || !options || options.credentials !== 'include' || Reflect.ownKeys(options).length !== 1
        || !Object.hasOwn(options, 'credentials')) return null;
    return url.href;
  }

  state.ready = (async () => {
    try {
      const widgets = page._exposed_chartWidgetCollection?.getAll?.();
      if (!widgets?.length) { state.close(); return false; }
      const stores = await Promise.all(widgets.map(widget => widget.lineToolsSynchronizer?.()?._options?.chartStorage?.()));
      const storage = stores[0];
      if (closed || !onMainLayout() || !storage || stores.some(store => store !== storage)
          || ['_fetchData', 'saveLineToolsAndGroups', 'removeLineTools'].some(method => typeof storage[method] !== 'function')) {
        state.close();
        return false;
      }

      function whileWriting(original) {
        return function (...args) {
          inFlight.clear();
          writeRevision++;
          writes++;
          const finish = () => { writes--; };
          try {
            const result = Reflect.apply(original, this, args);
            Promise.resolve(result).then(finish, finish);
            return result;
          } catch (error) {
            finish();
            throw error;
          }
        };
      }
      wrap(storage, 'saveLineToolsAndGroups', whileWriting);
      wrap(storage, 'removeLineTools', whileWriting);
      wrap(storage, '_fetchData', original => function (label, url, options) {
        const fetchNative = () => Reflect.apply(original, this, arguments);
        if (closed || this !== storage || writes || !onMainLayout()) return fetchNative();
        const request = requestKey(label, url, options);
        if (!request) return fetchNative();

        const now = page.performance.now();
        const existing = inFlight.get(request);
        if (existing && now - existing.startedAt <= 50) {
          existing.joined = true;
          counters.joined++;
          function retry() { counters.retried++; return fetchNative(); }
          return existing.result.then(() => {
            if (closed || existing.writeRevision !== writeRevision || existing.snapshot === undefined) return retry();
            try { return page.structuredClone(existing.snapshot); }
            catch { return retry(); }
          }, retry);
        }
        if (inFlight.size >= 32 && !existing) return fetchNative();

        const entry = { startedAt: now, writeRevision, joined: false, snapshot: undefined };
        counters.started++;
        entry.result = Promise.resolve(fetchNative()).then(value => {
          // Take the copy before any pane can parse or mutate its own DTO.
          if (entry.joined) {
            try { entry.snapshot = page.structuredClone(value); } catch {}
          }
          return value;
        }).finally(() => {
          // A completed response is never used by a new request.
          if (inFlight.get(request) === entry) inFlight.delete(request);
        });
        inFlight.set(request, entry);
        return entry.result;
      });
      installed = true;
      return true;
    } catch {
      state.close();
      return false;
    }
  })();
  return state.ready;
}

module.exports = { installMainDrawingReads };
