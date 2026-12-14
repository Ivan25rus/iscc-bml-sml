// Read-only comparison; does not change saved configuration or quote cadence.
const https = require('https');
const {performance} = require('perf_hooks');
const {MT5VPSAdapter} = require('./client');
const {connectionURL} = require('./secureAuth');

function distribution(samples) {
  const sorted = [...samples].sort((a,b)=>a-b);
  const p = share => sorted.length ? sorted[Math.ceil(sorted.length*share)-1] : null;
  return {samples:samples.length,median:p(.5),p95:p(.95),max:p(1)};
}

async function measurePath(config, seconds) {
  const adapter = new MT5VPSAdapter(config), connections = [adapter];
  const frames = [], processing = [], prices = {};
  const originalAccept = adapter.acceptQuoteFrame.bind(adapter);
  adapter.acceptQuoteFrame = (frame,options) => {
    const started = performance.now();if (!originalAccept(frame,options)) return false;
    processing.push(performance.now()-started);frames.push(performance.now());
    for (const [symbol,snapshot] of Object.entries(frame.snapshots)) {
      const row = prices[symbol] ||= {values:new Set(),ages:[]};
      row.values.add(`${snapshot.quote.bid}:${snapshot.quote.ask}`);
      if (Number.isFinite(snapshot.quote.utcTime)) row.ages.push(frame.capturedAt-snapshot.quote.utcTime*1000);
    }
    return true;
  };
  try {
    const state = await adapter.request('/management');
    const expected = [String(config.account),...(config.followers || []).filter(row=>row.enabled!==false).map(row=>String(row.account))];
    if (config.mirrorAccount && !expected.includes(String(config.mirrorAccount))) expected.push(String(config.mirrorAccount));
    for (const account of expected) {
      const accountState = state.accountStates?.[account];
      if (!accountState?.connected || String(accountState.account)!==account || accountState.server!==config.server) throw Error('Не подтверждено подключение счёта '+account);
    }
    const diagnosticsBefore = await adapter.request('/diagnostics');
    await adapter.health();
    await new Promise(resolve=>setTimeout(resolve,seconds*1000));
    if (frames.length < 2 || ![config.spxSymbol,config.ustecSymbol].every(symbol=>prices[symbol])) throw Error('Недостаточно кадров котировок SPX500/USTEC');
    const samples = [];
    for (let i=0;i<32;i++) {
      const timing = (await adapter.request('/management')).transportTiming;
      if (timing.reusedSocket) samples.push(timing.totalMs);
    }
    if (samples.length < 30) throw Error('Недостаточно ответов по открытому соединению');
    const accounts = {};
    for (const account of expected) {
      const connection = account===String(config.account) ? adapter : new MT5VPSAdapter({...config,account,routePrefix:'/accounts/'+account,followers:[],mirrorAccount:null});
      if (connection !== adapter) connections.push(connection);
      // Warm the dedicated execution connection with GET; no trading method.
      await connection.request('/health',undefined,{execution:true});
      const times = [];
      for (let i=0;i<30;i++) {
        const health = await connection.request('/health',undefined,{execution:true});
        // /health confirms the live MT5 account in its envelope; only
        // /management adds a connected flag. Missing is not disconnected.
        if (health.connected===false || String(health.account)!==account || health.server!==config.server) throw Error('Не подтверждён счёт '+account);
        if (!health.transportTiming.reusedSocket) throw Error('Соединение счёта переподключилось во время замера');
        times.push(health.transportTiming.totalMs);
      }
      accounts[account] = {healthResponseMs:distribution(times),rawMs:times};
    }
    const diagnostics = await adapter.request('/diagnostics');
    const before = frames.length;
    const intervals = frames.slice(1).map((at,i)=>at-frames[i]);
    adapter.streamRequest?.destroy();
    const deadline = Date.now()+5000;
    while (frames.length===before && Date.now()<deadline) await new Promise(resolve=>setTimeout(resolve,100));
    return {checkedAt:new Date().toISOString(),frames:frames.length,
      managementResponseMs:distribution(samples),managementRawMs:samples,accounts,
      arrivalIntervalMs:distribution(intervals),macProcessingMs:distribution(processing),
      instruments:Object.fromEntries(Object.entries(prices).map(([symbol,row])=>[symbol,{distinctPrices:row.values.size,changingPricesObserved:row.values.size>1,tickAgeMs:distribution(row.ages)}])),
      quoteReconnectConfirmed:frames.length>before,diagnosticsBefore,diagnostics};
  } finally {connections.forEach(connection=>connection.close());}
}

async function compareTransport(config, connectAddress, seconds=20) {
  if (!Number.isInteger(seconds) || seconds<2 || seconds>60) throw Error('Замер: 2–60 секунд');
  // Validate without opening the candidate or revealing any credentials.
  connectionURL({...config,connectAddress,clientKey:'validation-only'});
  const original = https.request;
  https.request = function(url,options,callback) {
    if (options.method !== 'GET' || !/^\/(?:accounts\/\d+\/)?(?:health|management|diagnostics|quotes)$/.test(url.pathname)) throw Error('Замер WireGuard разрешает только чтение');
    return original.call(this,url,options,callback);
  };
  const report = {startedAt:new Date().toISOString(),readOnly:true,tradeRequestsSent:0,quoteModeChanged:false,
    timingLimit:'Это время ответов VPS и поток котировок; время исполнения ордера брокером не измеряется.'};
  try {
    report.current = await measurePath(config,seconds);
    report.wireguard = await measurePath({...config,connectAddress},seconds);
    report.comparison = {managementMedianDeltaMs:report.wireguard.managementResponseMs.median-report.current.managementResponseMs.median,
      managementP95DeltaMs:report.wireguard.managementResponseMs.p95-report.current.managementResponseMs.p95};
  } catch (error) {report.error=error.message;}
  finally {https.request=original;}
  return report;
}
module.exports = {distribution,compareTransport};
