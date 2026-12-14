const https = require('https');
const {decodeReadGzip,MAX_REPLY_BYTES}=require('./readCompression');
const {managementFreshness}=require('./managementFreshness');
const {resolveSecureConfig,tlsOptions,connectionURL} = require('./secureAuth');
const { randomUUID } = require('crypto');
const { EventEmitter } = require('events');
const { performance } = require('perf_hooks');
const {followers,percentVolume}=require('./sizing');
const {ENTRY_PROTECTION_CAPABILITY,ACCOUNT_CONTROL_CAPABILITY,independentControls,isEntryPlanRow,entryPlanMetadata,entryProtectionBlock,exactEntryProtectionBlock}=require('./managementPolicy');
const { ExecutionAdapter } = require('../brokerage/comps/base');
const {EXACT_CLOSE_CAPABILITY,EXACT_PROTECTION_CAPABILITY,PARENT_PARTIAL_CAPABILITY,accountIds,controlEntry}=require('./entryControlState');
const {createQuoteFrameReader}=require('./quoteFrameReader');
const {isIndependentEntryControl}=require('./commandJournal');
const {normalizeTradingSymbol,isTradingSymbol,GOLD_ENTRY_CAPABILITY}=require('./tradingSymbols');

const INDEX_SYMBOLS = new Set(['SPX', 'SPX500', 'USTEC']);
const MAX_QUOTE_CAPTURE_AGE_MS = 1500;
const EXECUTION_WARM_INTERVAL_MS = 10000;
const EXECUTION_WARM_RETRY_MS = 2000;
function countExecutionSockets(sockets) {
  return Object.values(sockets || {}).flat().filter(socket => !socket.destroyed && socket.readable && socket.writable).length;
}
function isIndex(symbol) { return INDEX_SYMBOLS.has(String(symbol || '').toUpperCase().split(':').pop()); }
function validBidAsk(quote) {
  return Number.isFinite(quote?.bid) && quote.bid > 0 && Number.isFinite(quote.ask) && quote.ask >= quote.bid;
}

function entryCloseContext(state,entry,symbol,config) {
  const parent=state.entryPlans?.find(row=>row.id===entry.id);
  if(!parent || parent.executionPolicy!=='hybrid-market-limit-v1' || parent.symbol!==symbol
    || !parent.accounts || Array.isArray(parent.accounts) || !Object.keys(parent.accounts).length
    || parent.positionsConfirmed!==true || parent.hasOpenPositions!==true || parent.phase==='unknown'
    || parent.protectionPending || !Array.isArray(parent.children) || parent.children.some(child=>['sending','unknown'].includes(child.state)))throw Error('Нет подтверждённых данных позиций всего набора БМЛ/СМЛ. Обнови список.');
  const accounts=Object.keys(parent.accounts);
  if(accounts.length>32 || accounts.some(value=>!/^[1-9][0-9]{0,19}$/.test(value)))throw Error('Некорректные счета набора БМЛ/СМЛ.');
  const primary=state.accountStates?.[String(config.account)] || state;
  if(!primary.connected || !primary.capabilities?.includes(ENTRY_PROTECTION_CAPABILITY))throw Error('Обнови и подключи основной приёмник VPS для управления БМЛ/СМЛ.');
  for(const account of accounts) {
    const view=state.accountStates?.[account];
    if(!view?.connected || view.evidenceReady===false || String(view.account)!==account || view.server!==config.server || !view.capabilities?.includes(ENTRY_PROTECTION_CAPABILITY))throw Error('Нет подтверждённой связи с каждым счётом набора БМЛ/СМЛ.');
  }
  return {parent,accounts};
}

class MT5VPSAdapter extends ExecutionAdapter {
  constructor(config = {}, readPoolOwner = null) {
    super();
    this.config = resolveSecureConfig(config);
    this.readPoolOwner = readPoolOwner;
    this.provider = 'mt5-vps';
    this.commandJournal = null;
    this.inFlight = new Set();
    this.knownOrders = new Map();
    this.eventBus = new EventEmitter();
    this.lastStatus = { connected: false, message: 'MT5 VPS: не проверено' };
    this.snapshots = new Map();
    this.snapshotInflight = new Map();
    this.candleSnapshots = new Map(); this.candleSnapshotInflight = new Map();
    this.closed = false;
    this.streamRequest = null;
    this.streamTimer = null;
    this.streamFailures = 0;
    this.streamSnapshotRetryUsed = false;
    this.streamDiagnostics = {attempts:0,frames:0,discardedFrames:0,disconnects:0,lastFrameAt:null,maxGapMs:0};
    this.quoteContinuity=require('./quoteContinuity').createQuoteContinuity();
    this.agents = null;
    this.warming = null;
    this.quoteFast = false;
    this.capabilities = [];
    this.capabilitiesAt = 0;
    this.managementSnapshot = null;
    this.managementLeaseUntil = 0;
    this.managementHasPositions = false;
    this.quoteModePending = null;
  }
  on(...args) { return this.eventBus.on(...args); }
  emitLifecycle(name, value) {
    if (this.eventBus.listenerCount(name)) this.eventBus.emit(name, value);
    else this.events?.emit(name, value);
  }
  brokerSymbol(symbol) {
    const name = normalizeTradingSymbol(symbol);
    if (name === 'USTEC') return this.config.ustecSymbol;
    if (name === 'SPX500') return this.config.spxSymbol;
    if (isTradingSymbol(name)) return name;
    throw Error('Инструмент не поддерживается приёмником MT5 VPS');
  }
  candleSymbol(symbol) { return require('../tvListener/candle-mappings').brokerName(symbol); }
  async minuteBars(symbol,basis='bid') {
    if(basis!=='bid' && basis!=='ask')throw Error('Неизвестная сторона цены минутных баров MT5');
    const name=this.brokerSymbol(symbol),minute=Math.floor(Date.now()/60000);
    const key=`${name}:${basis}`;
    this.minuteBarsCache ||= new Map();this.minuteBarsReads ||= new Map();
    const cached=this.minuteBarsCache.get(key);
    if(cached?.minute===minute)return cached.value;
    if(this.minuteBarsReads.has(key))return this.minuteBarsReads.get(key);
    const pending=(async()=>{
      if(!this.capabilities.includes('minute-chart-bars-v1'))return null;
      if(basis==='ask' && !this.capabilities.includes('minute-chart-ask-v1'))throw Error('M1 Ask требует обновления приёмника MT5');
      const route='/minute-bars?symbol='+encodeURIComponent(name)+'&limit=30'+(basis==='ask'?'&basis=ask':'');
      const value=await this.request(route,undefined,{readTimeoutMs:7500});
      if(String(value.account)!==String(this.config.account) || value.server!==this.config.server || value.symbol!==name
        || value.timeframe!=='M1' || value.basis!==basis || !Array.isArray(value.bars) || value.bars.length>30
        || !Number.isFinite(value.capturedAt) || Math.abs(Date.now()-value.capturedAt)>60000
        || value.bars.some((row,index,rows)=>!Array.isArray(row) || row.length!==5 || !row.every(Number.isFinite)
          || row[0]<=0 || row[0]%60 || row[0]*1000>Date.now()+1000 || row.slice(1).some(x=>x<=0)
          || row[3]>Math.min(row[1],row[4]) || row[2]<Math.max(row[1],row[4]) || index && row[0]<=rows[index-1][0]))
        throw Error('Некорректные минутные бары MT5');
      if(basis==='ask'){
        const lastMinute=value.bars.at(-1)?.[0]*1000;
        if(!Number.isSafeInteger(value.lastTickAt) || !Number.isFinite(lastMinute) || value.lastTickAt<lastMinute
          || value.lastTickAt>=lastMinute+60000 || value.lastTickAt>value.capturedAt+1000)
          throw Error('Некорректное время минутных баров Ask');
      }
      this.minuteBarsCache.set(key,{minute,value});return value;
    })().finally(()=>this.minuteBarsReads.delete(key));
    this.minuteBarsReads.set(key,pending);return pending;
  }
  async validateCandleSymbols(symbols) {
    if (!Array.isArray(symbols) || symbols.length > 32) throw Error('Допускается до 32 инструментов переноса');
    const names = [...new Set(symbols.map(symbol => this.candleSymbol(symbol)))];
    if (!this.capabilities.includes('candle-levels-mappings')) await this.health();
    if (!this.capabilities.includes('candle-levels-mappings')) throw Error('Обновите приёмник на VPS для произвольных пар ТВ → MT5');
    const reply = await this.request('/candle-symbols?names=' + encodeURIComponent(JSON.stringify(names)));
    if (!Array.isArray(reply.symbols) || names.some(name => !reply.symbols.some(row => row.name === name)))
      throw Error('MT5 не подтвердил точные имена инструментов');
    return reply.symbols;
  }
  async getCandleSnapshot(symbol) {
    const name = this.candleSymbol(symbol);
    const tradingName = name === this.config.ustecSymbol ? 'USTEC' : name === this.config.spxSymbol ? 'SPX500'
      : name === 'XAUUSD' && this.capabilities.includes(GOLD_ENTRY_CAPABILITY) ? name : null;
    if (tradingName) {
      const data = await this.snapshot(tradingName);
      const cached = this.snapshots.get(name);
      return { ...data, symbol: name, provider: 'mt5-vps', quoteUpdatedAt: cached?.data === data ? cached.at : Date.now() };
    }
    const cached = this.candleSnapshots.get(name);
    if (cached && Date.now() - cached.quoteUpdatedAt < 250) return cached;
    if (!this.candleSnapshotInflight.has(name)) {
      if (this.candleSnapshotInflight.size >= 32) throw Error('Слишком много одновременных чтений свечных инструментов');
      const task = (async () => {
        if (!this.capabilities.includes('candle-levels-mappings')) await this.health();
        if (!this.capabilities.includes('candle-levels-mappings')) throw Error('Нужно обновить чтение инструментов на VPS');
        const data = await this.request('/candle-snapshot?symbol=' + encodeURIComponent(name));
        if (data.symbol !== name || !Number.isFinite(data.capturedAt) || Math.abs(Date.now() - data.capturedAt) > 1500
          || !Number.isFinite(data.quote?.bid) || data.quote.bid <= 0 || !Number.isFinite(data.quote?.ask) || data.quote.ask < data.quote.bid)
          throw Error('Нет свежей котировки выбранного инструмента MT5');
        const result = { ...data, provider: 'mt5-vps', quoteUpdatedAt: Date.now() };
        this.candleSnapshots.delete(name); this.candleSnapshots.set(name, result);
        while (this.candleSnapshots.size > 32) this.candleSnapshots.delete(this.candleSnapshots.keys().next().value);
        return result;
      })().finally(() => this.candleSnapshotInflight.delete(name));
      this.candleSnapshotInflight.set(name, task);
    }
    return this.candleSnapshotInflight.get(name);
  }
  createLinkedAdapter(account) {
    const id = String(account);
    return new MT5VPSAdapter({...this.config, account:id, routePrefix:`/accounts/${id}`,
      mirrorAccount:null, followers:[]}, this);
  }
  getAgents(tls) {
    return this.agents ??= {
      commands: new https.Agent({keepAlive:true, maxSockets:4, maxFreeSockets:4, ...tls}),
      execution: new https.Agent({keepAlive:true, maxSockets:2, maxFreeSockets:2, scheduling:'fifo', ...tls}),
      quotes: new https.Agent({keepAlive:true, maxSockets:1, maxFreeSockets:0, ...tls})
    };
  }
  observeExecutionProbe(ms,route) {
    if(!Number.isFinite(ms)||ms<0)return;
    const level=ms>700?'critical':ms>=400?'degraded':ms>=250?'elevated':'normal';
    const prev=this.executionLatency;
    const streak=ms>=400 ? (prev?.streak||0)+1 : 0;
    this.executionLatency={level,ms,route,streak,at:Date.now()};
    if(prev?.level!==level || streak===2 || Date.now()-(this.executionLatencyLogged||0)>=60000){
      this.executionLatencyLogged=Date.now();
      this.recordQuoteStream('execution-latency',streak===2?'sustained':level,this.executionLatency);
    }
  }
  request(route, payload, {execution = false, enrollment = false, readTimeoutMs, quoteProbe=false} = {}) {
    if(readTimeoutMs!==undefined && (payload || !Number.isInteger(readTimeoutMs) || readTimeoutMs<2500 || readTimeoutMs>15000
      || !['/health','/management','/diagnostics','/entry-events','/entry-plans','/entry-plan','/entry-plan-stop','/minute-bars'].includes(route.split('?')[0])))
      return Promise.reject(Error('Extended timeout is restricted to read-only requests'));
    const cfg = this.config;
    if (!cfg.enabled || !cfg.endpoint || !cfg.token || !cfg.caFile || !cfg.account || !cfg.server) return Promise.reject(Error('Подключение MT5 VPS не настроено'));
    let url;
    try { url = connectionURL(cfg); } catch (error) { return Promise.reject(error); }
    if (url.protocol !== 'https:' || url.username || url.password || url.search || url.hash) return Promise.reject(Error('MT5 VPS требует HTTPS'));
    const [pathname, query = ''] = route.split('?');
    const owner=this.readPoolOwner || this;
    const local=cfg.connectAddress==='127.0.0.1' && url.port==='9443';
    if(payload && owner.primaryResetting)return Promise.reject(Error('Восстанавливается подключение к VPS'));
    if(quoteProbe) {
      if(!local || !this.splitQuotes || route!=='/health' || payload || execution || cfg.routePrefix)
        return Promise.reject(Error('Invalid quote transport probe'));
      url.port='19446';
    }
    const auxiliary=local && owner.splitReads && !payload && !execution && !quoteProbe &&
      Date.now()>=(owner.readFallbackUntil || 0) &&
      ['/management','/minute-bars','/entry-events','/entry-plans','/diagnostics','/candle-levels','/chart-recorder','/orders'].includes(pathname);
    if(auxiliary)url.port='19447';
    url.pathname = (cfg.routePrefix || '') + pathname;
    url.search = query;
    const tls = tlsOptions(cfg);
    const agents = this.getAgents(tls);
    const body = payload ? Buffer.from(JSON.stringify(payload)) : null;
    // Share the coordinator's status sockets across linked-account reads.
    // Each response must still match its own account and broker identity.
    const readOwner = !body && !execution && this.readPoolOwner && !this.readPoolOwner.closed ? this.readPoolOwner : this;
    let agent=execution ? agents.execution : readOwner.getAgents(tls).commands;
    if(!execution && ['/candle-levels','/chart-recorder','/tradehub-roles'].includes(pathname)){
      // Trading and its preparation never queue behind line synchronization.
      this.agents.levelSync ||= new https.Agent({keepAlive:true,maxSockets:1,maxFreeSockets:1,...tls});
      agent=this.agents.levelSync;
    }
    if(!body && pathname==='/minute-bars'){
      this.agents.chartHistory ||= new https.Agent({keepAlive:true,maxSockets:1,maxFreeSockets:1,scheduling:'fifo',...tls});
      agent=this.agents.chartHistory;
    }
    if(!body && pathname==='/entry-events'){
      // A ten-second long poll must not occupy a current-state read socket.
      this.agents.entryEvents ||= new https.Agent({keepAlive:true,maxSockets:1,maxFreeSockets:1,scheduling:'fifo',...tls});
      agent=this.agents.entryEvents;
    }
    const priorityPool=execution && body && (['/place','/place-followers','/entry-plan','/entry-plan-admit'].includes(pathname) ? 'entryOpening'
      : pathname==='/entry-plan-stop' ? 'entryStop' : pathname==='/entry-plan-continue' ? 'entryControl'
      : ['/entry-plan-close','/entry-plan-protection','/close','/modify','/cancel'].includes(pathname) ? 'entrySafety' : null);
    if(priorityPool && Object.values(agent.sockets || {}).reduce((count,rows)=>count+rows.length,0)>=agent.maxSockets) {
      // Keep the prepared sockets on the ordinary path. If both are occupied,
      // Opening, cancellation and protection each retain an independent,
      // bounded path when background warm-up or another command is pending.
      const pool=priorityPool;
      this.agents[pool] ||= new https.Agent({keepAlive:true,maxSockets:2,maxFreeSockets:2,scheduling:'fifo',...tls});
      agent=this.agents[pool];
    }
    const started = Date.now(), startedPerf = performance.now();
    const timing = {startedAt:started,port:url.port};
    const compact=execution && body && !cfg.routePrefix && ['/entry-plan-close','/entry-plan-protection','/entry-parent-take'].includes(pathname);
    const probe=local && execution && !body && !cfg.routePrefix && ['/health','/entry-readiness'].includes(pathname);
    const entryArm=execution && body && ['/entry-plan','/entry-plan-admit'].includes(pathname);
    const transportProbe=quoteProbe || execution && !body && pathname==='/entry-readiness';
    return new Promise((resolve, reject) => {
      let deadline,readTimer,request,readFinished=false,writeStarted=false;
      const traceRead=!body && ['/health','/management','/snapshot','/orders','/position-presence','/diagnostics','/minute-bars'].includes(pathname);
      const managementView=pathname==='/management' ? {
        view:url.searchParams.get('view')==='active' ? 'active' : 'full',
        watch:url.searchParams.has('watch'),receipts:url.searchParams.has('receipts')
      } : {};
      const readDetail=()=>({account:String(cfg.account),route:pathname,...managementView,startedAt:started,
        elapsedMs:Number((performance.now()-startedPerf).toFixed(2)),reusedSocket:timing.reusedSocket,
        firstByteMs:timing.firstByteMs});
      const finishRead=(ok,failure)=>{
        if(readFinished)return;readFinished=true;clearTimeout(deadline);clearTimeout(readTimer);
        if(!body && !quoteProbe && local && (auxiliary || ['/health','/entry-readiness','/snapshot'].includes(pathname))) {
          if(ok || ['deadline','ECONNREFUSED','ECONNRESET','EPIPE','ETIMEDOUT','response-aborted'].includes(failure))
            owner.onTransportResult?.(auxiliary?'reads':'primary',ok);
        }
        if(traceRead && (!ok || performance.now()-startedPerf>=750))this.recordQuoteStream('read-complete',ok ? 'slow-read' : 'failed-read',
          {...readDetail(),ok,...(!ok ? {failure} : {})});
      };
      const fail=(error,failure)=>{
        if(readFinished)return;
        finishRead(false,failure || (/^[A-Z_0-9]{1,40}$/.test(error.code || '') ? error.code : 'response'));
        if(!transportProbe && (pathname!=='/minute-bars' || body))this.lastStatus={connected:false,message:error.message,at:Date.now()};
        // A broken reply settles once. The caller retains any uncertain trade
        // result; neither transport cleanup nor status polling resends it.
        if(request && !request.destroyed)request.destroy(error);
        if(entryArm && !writeStarted)error.entryArmNotSent=true;
        reject(error);
      };
      const writeRequest=()=>{
        if(readFinished || writeStarted)return;
        writeStarted=true;
        if(body)request.write(body);
        request.end();
      };
      request = https.request(url, {
        method: body ? 'POST' : 'GET', ...tls, agent,
        headers: { authorization: `Bearer ${cfg.token}`, ...(body ? { 'content-type': 'application/json', 'content-length': body.length } : {'accept-encoding':'gzip'}),
          ...(compact?{'accept-encoding':'gzip','x-iscc-reply':'compact-v1'}:{}),...(probe?{'x-iscc-timing':'1'}:{}) }
      }, response => {
        timing.firstByteMs=Number((performance.now()-startedPerf).toFixed(2));
        response.on('error',fail);
        response.on('aborted',()=>fail(Error('MT5 VPS: ответ соединения прерван'),'response-aborted'));
        response.on('close',()=>{if(!response.complete)fail(Error('MT5 VPS: ответ соединения прерван'),'response-aborted');});
        const encoding=(response.headers?.['content-encoding'] || 'identity').toLowerCase();
        if(encoding!=='identity' && ((body && !compact) || encoding!=='gzip')){response.resume?.();fail(Error('Неподдерживаемое сжатие ответа MT5'));return;}
        // Full bounded entry journals can exceed 1 MiB. Only reads receive the
        // larger budget; command replies keep their existing 1 MiB limit.
        const maxReplyBytes=body ? 1024*1024 : MAX_REPLY_BYTES;
        let data = '', size = 0;const chunks=[];
        response.on('data', chunk => { if(readFinished)return;size += chunk.length; if (size > maxReplyBytes) fail(Error('Слишком большой ответ MT5')); else if(encoding==='gzip')chunks.push(Buffer.from(chunk));else data += chunk; });
        const complete = data => {
          if(readFinished)return;
          try {
            const result = JSON.parse(data);
            if (response.statusCode !== 200) {
              fail(Error(result.error || `MT5 VPS: ${response.statusCode}`),`http-${response.statusCode}`);
              return;
            }
            if (Number(result.account) !== Number(cfg.account) || result.server !== cfg.server) {
              fail(Error('MT5 VPS: другой счёт или сервер'),'account-identity');
              return;
            }
            if (Array.isArray(result.capabilities)) { this.capabilities = result.capabilities; this.capabilitiesAt = Date.now(); }
            if (!cfg.routePrefix && ['/health','/management'].includes(pathname) && Array.isArray(result.linkedAccounts)
                && result.linkedAccounts.every(account=>/^[1-9][0-9]{0,19}$/.test(String(account)))) {
              this.remoteAccounts=result.linkedAccounts.map(String);
            }
            if(!transportProbe)this.lastStatus = { connected: true, message: `MT5 VPS · ${result.account} · ${Date.now()-started} мс${result.tradingEnabled === false ? ' · только чтение' : ''}`, at:Date.now() };
            timing.totalMs = Number((performance.now()-startedPerf).toFixed(2));
            timing.replyBytes=size;
            timing.receiveMs=Number((timing.bodyCompleteMs-timing.firstByteMs).toFixed(2));
            timing.decodeMs=Number((timing.totalMs-timing.bodyCompleteMs).toFixed(2));
            // Optional diagnostics must never turn a valid receipt into an uncertain result.
            try {
              if(compact){
                timing.encoding=encoding;
                const metrics=JSON.parse(response.headers?.['x-iscc-timing']||'null');
                if(metrics && /^[a-f0-9]{32}$/.test(metrics.trace) && metrics.responseBytes===size){
                  timing.vps=metrics;
                  const processing=metrics.beforeSerializeMs+metrics.serializeMs+metrics.packMs;
                  if(Number.isFinite(processing))timing.outsideHandlerMs=Number((timing.firstByteMs-processing).toFixed(2));
                }
              }
              if(probe){
                if(timing.reusedSocket)this.observeExecutionProbe(timing.totalMs,pathname);
                const writes=JSON.parse(response.headers?.['x-iscc-writes']||'[]');
                if(Array.isArray(writes))for(const [trace,ms] of writes.slice(-8)){
                  if(!/^[a-f0-9]{32}$/.test(trace)||!Number.isFinite(ms)||ms<0)continue;
                  this.seenWrites ||= [];
                  if(this.seenWrites.includes(trace))continue;
                  this.seenWrites=[...this.seenWrites.slice(-15),trace];
                  this.recordQuoteStream('command-write','vps-write',{trace,responseWriteMs:ms});
                }
              }
            } catch { /* Ignore malformed optional telemetry. */ }
            if(body && execution) {
              const serverMs=result.serverTiming?.closeCoordinator?.totalMs ?? result.result?.timings?.server?.closeCoordinator?.totalMs;
              if(Number.isFinite(serverMs)) timing.beforeHeadersOutsideCoordinatorMs=Number((timing.firstByteMs-serverMs).toFixed(2));
              this.recordQuoteStream('command-complete','execution-timing',{...timing,route:pathname,status:result.result?.status});
            }
            Object.defineProperty(result,'transportTiming',{value:timing,enumerable:false});
            finishRead(true);
            resolve(result);
          } catch (error) { fail(error); }
        };
        response.on('end', () => {
          if(readFinished)return;
          timing.bodyCompleteMs=Number((performance.now()-startedPerf).toFixed(2));
          if(encoding==='gzip')decodeReadGzip(Buffer.concat(chunks),maxReplyBytes).then(complete,fail);
          else complete(data);
        });
      });
      request.on('socket',socket => {
        timing.socketWaitMs = Number((performance.now()-startedPerf).toFixed(2));
        timing.reusedSocket = request.reusedSocket;
        // An agent can hand an already authorized socket directly to a
        // queued request without setting ClientRequest.reusedSocket.
        if (socket.authorized===true) {
          if(entryArm)writeRequest();
        } else {
          socket.once('secureConnect',() => {
            timing.tlsReadyMs = Number((performance.now()-startedPerf).toFixed(2));
            // Before this point a new connection has not written any part
            // of the opening request, so failure is a definitive non-send.
            if(entryArm)writeRequest();
          });
        }
      });
      request.on('finish',() => { timing.sentAt = Date.now(); timing.writeMs = Number((performance.now()-startedPerf).toFixed(2)); });
      // Waiting longer for an execution reply never renews or resends its command.
      const enrollmentWait=enrollment && ['/account-discovery','/account-register'].includes(pathname) && body;
      deadline = setTimeout(() => fail(Error('MT5 VPS: время ожидания истекло'),'deadline'),enrollmentWait ? 15000 : execution && body ? 5000 : readTimeoutMs ?? 2500);
      if(traceRead){readTimer=setTimeout(()=>this.recordQuoteStream('read-pending','slow-read',readDetail()),750);readTimer.unref?.();}
      request.on('error', fail);
      if(body) {
        owner.pendingWrites=(owner.pendingWrites || 0)+1;
        request.once('close',()=>{owner.pendingWrites--;});
      }
      if(!entryArm)writeRequest();
    });
  }
  acceptQuoteFrame(frame, {discardStale = false} = {}) {
    const cfg = this.config;
    if (Number(frame.account) !== Number(cfg.account) || frame.server !== cfg.server) throw Error('MT5 VPS: другой счёт или сервер');
    const allowed = new Set([cfg.spxSymbol,cfg.ustecSymbol]);
    const entries = Object.entries(frame.snapshots || {});
    const unavailable=frame.unavailableSymbols===undefined ? [] : frame.unavailableSymbols;
    if(!Array.isArray(unavailable) || unavailable.length>allowed.size || new Set(unavailable).size!==unavailable.length
      || unavailable.some(symbol=>!allowed.has(symbol) || Object.hasOwn(frame.snapshots,symbol)))
      throw Error('MT5 VPS: некорректный список недоступных котировок');
    for (const [symbol, data] of entries) {
      if (!allowed.has(symbol) || Number(data.account) !== Number(cfg.account) || data.server !== cfg.server
          || !validBidAsk(data.quote)) {
        throw Error('MT5 VPS: некорректная котировка');
      }
    }
    // Older receivers and clients can still share the original index frame.
    const gold = frame.additionalSnapshots?.XAUUSD;
    const goldAvailable = gold?.symbol === 'XAUUSD' && String(gold.account) === String(cfg.account)
      && gold.server === cfg.server && validBidAsk(gold.quote);
    if (!entries.length && !goldAvailable) throw Error('MT5 VPS: пустой поток котировок');
    const at = Date.now();
    // A queued old frame is never a usable quote. Keep reading the same
    // authenticated stream so a fresh frame behind it can restore prices.
    if (!Number.isFinite(frame.capturedAt) || Math.abs(at-frame.capturedAt) > MAX_QUOTE_CAPTURE_AGE_MS) {
      if (discardStale && Number.isFinite(frame.capturedAt) && at-frame.capturedAt > MAX_QUOTE_CAPTURE_AGE_MS) return false;
      throw Error('MT5 VPS: поток котировок устарел');
    }
    require('./entryIntentClock').rememberServerClock(this,frame.capturedAt);
    const missing = !goldAvailable && (gold !== undefined || frame.unavailableAdditionalSymbols?.includes?.('XAUUSD'))
      ? [...unavailable,'XAUUSD'] : unavailable;
    if(missing.length) {
      this.unavailableQuotes ||= new Set();
      const changed=[];
      for(const symbol of missing) {
        this.snapshots.delete(symbol);
        if(!this.unavailableQuotes.has(symbol))changed.push(symbol);
        this.unavailableQuotes.add(symbol);
      }
      if(changed.length)this.eventBus.emit('quote:stale',changed);
    }
    if (goldAvailable) entries.push(['XAUUSD',gold]);
    for (const [symbol, data] of entries) {
      this.unavailableQuotes?.delete(symbol);
      this.snapshots.set(symbol,{data,at});
      this.eventBus.emit('quote:updated',{symbol,quote:data.quote,metadata:data.metadata,at});
    }
    return true;
  }
  recordQuoteStream(event, reason, timing) {
    const row={at:new Date().toISOString(),event,reason,...this.streamDiagnostics,...(timing ? {timing} : {})};
    this.eventBus.emit('quote:stream-status',row);
    if (!this.quoteLogFile) return;
    return require('./diagnosticLog').diagnosticLog.append(this.quoteLogFile,row);
  }
  ensureQuoteStream() {
    const cfg = this.config;
    if (this.closed || this.streamRequest || this.streamTimer || !cfg.enabled || !cfg.endpoint || !cfg.token || !cfg.caFile) return;
    let request, freshnessTimer, freshnessDue, backlogTimer, loopTimer, frameReader, reason='connection-closed', accepted=false, discarding=false;
    const backlogGrowing = require('./quoteContinuity').createQuoteBacklogDetector();
    const earlyBacklog = require('./quoteContinuity').createQuoteBacklogDetector(2000);
    let deliveryTimer,returnTimer;
    const fail=(code,error)=>{frameReader?.close();if (!request?.destroyed) {reason=code;request?.destroy(error);}};
    const checkFreshness=()=>{
      freshnessTimer=null;
      const remaining=freshnessDue-performance.now();
      if(remaining<=0){fail(accepted ? 'no-fresh-frames' : 'connection-or-first-frame-timeout',Error('Quote stream freshness timeout'));return;}
      freshnessTimer=setTimeout(checkFreshness,remaining);freshnessTimer.unref?.();
    };
    const watchFreshness=()=>{
      freshnessDue=performance.now()+5000;
      if(!freshnessTimer){freshnessTimer=setTimeout(checkFreshness,5000);freshnessTimer.unref?.();}
    };
    try {
      const url = connectionURL(cfg);
      if (url.protocol !== 'https:' || url.username || url.password || url.search || url.hash) return;
      url.pathname = '/quotes';
      // Only the continuous GET changes port. Preserve the saved TLS identity,
      // command pool and one-shot snapshot recovery on the primary forward.
      const split = this.splitQuotes === true && !cfg.routePrefix &&
        cfg.connectAddress === '127.0.0.1' && url.port === '9443';
      const dedicated = split && !this.quoteFallback;
      const checkDedicated=async()=>{
        if(this.closed || request!==this.streamRequest || request.destroyed)return;
        try {
          await this.request('/health',undefined,{quoteProbe:true});
          if(this.closed || request!==this.streamRequest || request.destroyed)return;
          this.nextQuoteReturn=Date.now()+60000;
          this.quoteFallback=false;
          fail('dedicated-restored',Error('Dedicated quote tunnel ready'));
        } catch {
          if(this.closed || request!==this.streamRequest || request.destroyed)return;
          this.onTransportResult?.('quotes',false);
          returnTimer=setTimeout(checkDedicated,15000);returnTimer.unref?.();
        }
      };
      if (dedicated) url.port = '19446';
      this.streamDiagnostics.quoteRoute = dedicated ? 'dedicated' : split ? 'fallback' : 'primary';
      const tls = tlsOptions(cfg);
      const {quotes} = this.getAgents(tls);
      this.streamDiagnostics.attempts++;
      let lastLoop=performance.now();
      loopTimer=setInterval(()=>{
        const now=performance.now(),delay=now-lastLoop-250;lastLoop=now;
        if(delay>=500)this.recordQuoteStream('local-delay','mac-event-loop',{delayMs:Number(delay.toFixed(2)),continuity:this.quoteContinuity.summary()});
      },250);
      loopTimer.unref?.();
      request = https.request(url,{method:'GET',agent:quotes,...tls,
        headers:{authorization:`Bearer ${cfg.token}`}}, response => {
        if (response.statusCode !== 200) { response.resume(); fail('http-'+response.statusCode,Error('Quote stream unavailable')); return; }
        response.setEncoding('utf8');
        frameReader=createQuoteFrameReader((frame,arrival)=>{
                const workStarted=performance.now();
                const usable=this.acceptQuoteFrame(frame,{discardStale:true});
                const timing=this.quoteContinuity.observe(frame.capturedAt,arrival.receivedAt,arrival.arrivalPerf,usable,this.streamDiagnostics.attempts,
                  {...arrival,publishedAt:frame.publishedAt,writeStartedAt:frame.writeStartedAt,quoteTiming:frame.quoteTiming,frameWorkMs:performance.now()-workStarted});
                this.eventBus.emit('quote:timing',timing);
                if (timing.arrivalGapMs>=750 || timing.captureGapMs>=750) this.recordQuoteStream('frame-gap','capture-vs-arrival',timing);
                const reconnect = backlogGrowing(timing);
                const delayed = earlyBacklog(timing);
                // Allow small bursts to drain. Growing delivery latency on
                // consecutive gaps can leave newer quotes stuck in this socket.
                watchFreshness();
                if (!usable) {
                  this.streamDiagnostics.discardedFrames++;
                  if (reconnect && performance.now() >= (this.streamBacklogRetryAfter || 0)) {
                    this.streamBacklogRetryAfter = performance.now() + 30_000;
                    this.recordQuoteStream('delayed','stale-backlog-growing',timing);
                    fail('stale-backlog-growing',Error('Quote stream delivery delays are growing'));
                    return;
                  }
                  // Allow a queued fresh frame to drain before replacing only
                  // the quote socket. Share the existing 30s reconnect budget.
                  if (delayed && !deliveryTimer && performance.now() >= (this.streamBacklogRetryAfter || 0)) {
                    deliveryTimer=setTimeout(()=>{
                      deliveryTimer=null;
                      if (this.closed || request.destroyed || this.streamRequest!==request || !discarding
                          || performance.now() < (this.streamBacklogRetryAfter || 0)) return;
                      this.streamBacklogRetryAfter=performance.now()+30_000;
                      this.recordQuoteStream('delayed','delivery-backlog',timing);
                      fail('delivery-backlog',Error('Quote delivery backlog did not drain'));
                    },250);
                    deliveryTimer.unref?.();
                  }
                  if (!backlogTimer) {
                    backlogTimer=setTimeout(()=>fail('stale-backlog-timeout',Error('Quote backlog did not recover')),15000);
                    backlogTimer.unref?.();
                  }
                  if (!discarding) this.recordQuoteStream('delayed','expired-frame',timing);
                  discarding=true;
                  return;
                }
                clearTimeout(deliveryTimer);deliveryTimer=null;
                clearTimeout(backlogTimer);backlogTimer=null;
                const now=Date.now(),previous=this.streamDiagnostics.lastFrameAt;
                const gap=previous===null ? 0 : Math.max(0,now-previous);
                this.streamDiagnostics.maxGapMs=Math.max(this.streamDiagnostics.maxGapMs,gap);
                this.streamDiagnostics.lastFrameAt=now;
                this.streamDiagnostics.frames++;
                if(!accepted && dedicated){this.nextQuoteReturn=0;this.onTransportResult?.('quotes',true);}
                if(!accepted && split && !dedicated) {
                  returnTimer=setTimeout(checkDedicated,Math.max(10000,(this.nextQuoteReturn || 0)-Date.now()));returnTimer.unref?.();
                }
                if (split && now >= (this.nextQuoteSummary || 0)) {
                  this.nextQuoteSummary = now + 30000;
                  this.recordQuoteStream('summary','quote-route');
                }
                this.streamFailures=0;
                this.streamSnapshotRetryUsed=false;
                if (!accepted || discarding || gap>=1000) this.recordQuoteStream('receiving',discarding ? 'backlog-recovered' : !accepted ? 'first-frame' : 'gap-recovered',timing);
                accepted=true;discarding=false;
        },error=>fail('invalid-frame',error));
        response.on('data',chunk=>frameReader.push(chunk));
        response.on('error',error => fail('response-error',error));
        response.on('end',() => fail('response-ended'));
        response.on('close',() => {if (!request.destroyed) fail('response-closed');});
      });
      this.streamRequest = request;
      watchFreshness();
      request.on('error',() => {if(reason==='connection-closed')reason='transport-error';});
      request.on('close',() => {
        clearTimeout(returnTimer);
        frameReader?.close();
        clearTimeout(freshnessTimer);
        clearTimeout(deliveryTimer);
        clearTimeout(backlogTimer);
        clearInterval(loopTimer);
        if (this.streamRequest !== request) return;
        this.streamRequest = null;
        const hadQuotes = this.snapshots.size > 0;
        this.snapshots.clear();
        this.unavailableQuotes?.clear();
        if (hadQuotes) this.eventBus.emit('quote:stale');
        if (!this.closed) {
          // A failed initial dial may mean launchd is still starting. Use
          // one primary attempt, then prefer dedicated on the next reconnect.
          const stalled=['no-fresh-frames','stale-backlog-growing','stale-backlog-timeout','delivery-backlog'].includes(reason);
          this.quoteFallback = dedicated && (!accepted || stalled);
          if(this.quoteFallback)this.onTransportResult?.('quotes',false);
          this.streamDiagnostics.disconnects++;
          this.recordQuoteStream('disconnected',reason);
          const retryMs=reason==='dedicated-restored'?0:Math.min(5000,250*2**Math.min(this.streamFailures++,5));
          this.streamTimer = setTimeout(() => { this.streamTimer=null; this.ensureQuoteStream(); },retryMs);
          this.streamTimer.unref?.();
        }
      });
      request.end();
    } catch { clearTimeout(freshnessTimer);clearTimeout(deliveryTimer);clearTimeout(backlogTimer);clearInterval(loopTimer); request?.destroy(); }
  }
  close() {
    this.closed = true;
    for(const timer of this.proofTimers?.values() || [])clearTimeout(timer);
    this.proofTimers?.clear();
    clearTimeout(this.streamTimer);
    this.streamTimer = null;
    this.streamRequest?.destroy();
    for(const agent of Object.values(this.agents || {}))agent.destroy();
    this.linkedWarmConnection?.close();
    this.snapshots.clear();
  }
  async health() {
    const result = await this.request('/health');
    if (Array.isArray(result.capabilities)) { this.capabilities = result.capabilities; this.capabilitiesAt = Date.now(); }
    if (!this.config.routePrefix && result.capabilities?.includes('quote-stream')) this.ensureQuoteStream();
    return result;
  }
  validateManagementState(state, endpointState=state) {
    if(state?.evidenceReady===false){const error=Error('Проверяем состояние сделки');error.code='MT5_VIEW_PENDING';throw error;}
    if (!state?.connected || Number(state.account) !== Number(this.config.account) || state.server !== this.config.server
      || !Array.isArray(state.orders) || !Array.isArray(state.capabilities)) throw Error('Некорректный снимок счёта MT5');
    // A nested account view describes its native worker. Entry-engine routing
    // belongs to the authenticated endpoint, whose coordinator can support a
    // newer protocol than either native worker. Never replace it with a child.
    if(Array.isArray(endpointState?.capabilities)
      && (Number(endpointState.account)!==Number(this.config.account) || endpointState.server!==this.config.server))
      throw Error('Некорректный источник возможностей MT5');
  }
  acceptManagementState(state, endpointState=state) {
    this.validateManagementState(state,endpointState);
    const old=this.managementNativeState;
    if(old && old.managementEpoch===state.managementEpoch && Number.isFinite(old.checkedAt)
      && Number.isFinite(state.checkedAt) && state.checkedAt<old.checkedAt)return false;
    this.managementNativeState={checkedAt:state.checkedAt,managementEpoch:state.managementEpoch};
    this.managementSnapshot = {at:Date.now(),rows:JSON.parse(JSON.stringify(state.orders))};
    this.managementHasPositions = state.orders.some(row=>row.__isPosition);
    if(Array.isArray(endpointState?.capabilities)) {
      this.capabilities = [...endpointState.capabilities]; this.capabilitiesAt = Date.now();
    }
    this.rememberProtectionDispatch(endpointState);
    return true;
  }
  rememberProtectionDispatch(state) {
    // Retain authenticated routing identity only. The VPS must prove the
    // captured position again; this cache never authorizes an entry or close.
    if(!this.capabilities.includes(EXACT_PROTECTION_CAPABILITY) || !state)return;
    const identity=view=>({account:view.account,server:view.server,capabilities:[...(view.capabilities || [])]});
    this.protectionDispatchState={...identity(state),accountStates:Object.fromEntries(
      Object.entries(state.accountStates || {}).map(([account,view])=>[account,identity(view)]))};
  }
  cacheManagementResponse(raw,generation,{allowPartial=false}={}) {
    const state=managementFreshness(raw,Date.now());
    const own=state.accountStates?.[String(this.config.account)] || state;
    // The authenticated coordinator can return useful peer evidence while
    // the primary is checking. Do not promote that reply to the trade cache.
    if(allowPartial && own?.evidenceReady===false && String(own.account)===String(this.config.account)
      && own.server===this.config.server)return state;
    this.validateManagementState(own,state);
    this.managementCache ||= new (require('./managementCache').ManagementCache)();
    const selected=this.managementCache.commit(raw,generation);
    const current=managementFreshness(selected,Date.now());
    this.acceptManagementState(current.accountStates?.[String(this.config.account)] || current,current);
    this.managementStateView=selected;this.managementStateAt=Date.now();
    return state; // Preserve the exact query's own evidence for its caller.
  }
  async findManagementTarget(target, position) {
    let cached = this.managementSnapshot;
    const age = cached ? Date.now()-cached.at : Infinity;
    if (age < 0 || age > 5000) {
      await this.managementState({maxAgeMs:0});
      cached=this.managementSnapshot;
    }
    const symbol = this.brokerSymbol(target.symbol);
    const row = cached.rows.find(row=>String(row.ticket)===String(target.ticket) && row.symbol===symbol && row.__isPosition===position);
    if (!row) throw Error('Позиция или заявка уже отсутствует. Обнови список.');
    return {...row}; // Only the server snapshot supplies routing and current volume.
  }
  async maintainExecutionWarmth({keepReady=false}={}) {
    const now = Date.now();
    if (this.closed || this.connectionRestarting || (!keepReady && !this.managementHasPositions && now>=this.managementLeaseUntil)) return;
    const agent = this.agents?.execution;
    // During dispatch leave every idle socket available for trading controls.
    if (keepReady && countExecutionSockets(agent?.sockets)) return;
    const lostSocket = keepReady && countExecutionSockets(agent?.freeSockets)<2;
    if (!lostSocket && this.executionWarmAt && now-this.executionWarmAt<EXECUTION_WARM_INTERVAL_MS) return;
    if (this.executionWarmAttemptAt && now-this.executionWarmAttemptAt<EXECUTION_WARM_RETRY_MS) return;
    this.executionWarmAttemptAt = now;
    if (keepReady) await this.warmExecutionSockets({lightweight:true});
    else await this.warmExecutionConnection();
  }
  async managementState({maxAgeMs=5000,watch,allowPartial=false,readTimeoutMs}={}) {
    // Ticket histories are requested only for the captured opening group.
    // They must never be satisfied by an ordinary cached management snapshot.
    if (watch?.length) {
      const key=JSON.stringify(watch.map(row=>[String(row.account),String(row.ticket),row.symbol]).sort());
      this.managementWatchedReads ||= new Map();
      if(this.managementWatchedReads.has(key))return this.managementWatchedReads.get(key);
      const generation=this.managementRequestGeneration=(this.managementRequestGeneration || 0)+1;
      const pending=this.request(this.managementRoute(watch),undefined,{readTimeoutMs}).then(raw=>this.cacheManagementResponse(raw,generation))
        .finally(()=>{if(this.managementWatchedReads.get(key)===pending)this.managementWatchedReads.delete(key);});
      this.managementWatchedReads.set(key,pending);
      return pending;
    }
    const age=Date.now()-Number(this.managementStateAt || 0);
    if (this.managementStateView && age>=0 && age<=maxAgeMs) return managementFreshness(this.managementStateView,this.managementStateAt);
    if (!this.managementReading) this.managementReading=(async()=>{
      const generation=this.managementRequestGeneration=(this.managementRequestGeneration || 0)+1;
      const raw=await this.request(this.managementRoute(),undefined,{readTimeoutMs});
      return this.cacheManagementResponse(raw,generation,{allowPartial:true});
    })().finally(()=>{this.managementReading=null;});
    const state=await this.managementReading;
    if(!allowPartial)this.validateManagementState(state.accountStates?.[String(this.config.account)] || state,state);
    return state;
  }
  managementRoute(watch) {
    const query=[];
    if(watch?.length)query.push('watch='+encodeURIComponent(JSON.stringify(watch)));
    if(!this.config.routePrefix && this.capabilities.includes('management-active-v1'))query.push('view=active');
    return '/management'+(query.length?'?'+query.join('&'):'');
  }
  // Explicit full history remains available without replacing the current
  // position proof cache or affecting native command preflight.
  async managementHistory() {return this.request('/management');}
  async maintainManagementSnapshot() {
    const age=Date.now()-Number(this.managementSnapshot?.at || 0);
    const interested=this.managementHasPositions || Date.now()<this.managementLeaseUntil;
    if (this.closed || (age>=0 && age<(interested ? 2000 : 10000))) return null;
    return this.managementState({maxAgeMs:-1,allowPartial:!this.config.routePrefix});
  }
  async managementOrders() {
    const age=Date.now()-Number(this.managementSnapshot?.at || 0);
    if (!this.managementSnapshot || age<0 || age>5000) await this.managementState({maxAgeMs:0});
    return JSON.parse(JSON.stringify(this.managementSnapshot.rows));
  }
  async warmExecutionSockets({lightweight=false}={}) {
    if (this.closed || this.connectionRestarting) return;
    if (this.executionSocketsWarming) return this.executionSocketsWarming;
    const hasPair = countExecutionSockets(this.agents?.execution?.freeSockets)>=2;
    // Independent account engines answer readiness from coordinator memory.
    // Legacy receivers and explicit preparation retain their health check.
    const route = lightweight && !this.config.routePrefix && this.capabilities.includes('independent-account-engines-v5')
      ? '/entry-readiness' : '/health';
    this.executionSocketsWarming = (async () => {
      // FIFO rotates the two idle sockets. Keep one free during each heartbeat.
      const results = await Promise.all(Array.from({length:hasPair ? 1 : 2},
        () => this.request(route,undefined,{execution:true})));
      if (this.closed) return;
      this.executionWarmAt = Date.now();
      return results[0];
    })().finally(() => { this.executionSocketsWarming=null; });
    return this.executionSocketsWarming;
  }
  async warmExecutionConnection() {
    if (this.closed || this.connectionRestarting) return;
    if (this.warming) return this.warming;
    this.warming = (async () => {
      const result = await this.warmExecutionSockets();
      if (this.closed) return;
      if (this.config.mirrorAccount) {
        // Check the secondary connection without starting another quote stream.
        this.linkedWarmConnection ||= this.createLinkedAdapter(this.config.mirrorAccount);
        await this.linkedWarmConnection.request('/health');
      }
      if (this.quoteFast) await this.syncQuoteMode();
      return result;
    })().finally(() => { this.warming=null; });
    return this.warming;
  }
  setQuoteFast(enabled) {
    const next = enabled === true;
    if (this.quoteFast === next) return;
    this.quoteFast = next;
    this.syncQuoteMode().catch(() => {});
  }
  async syncQuoteMode() {
    if (this.closed || !this.capabilities.includes('adaptive-quotes')) return;
    if (this.quoteModePending) return this.quoteModePending;
    // A separate status socket changes cadence; order sockets stay available.
    // If proximity changes during a request, send the latest mode afterwards.
    this.quoteModePending = (async () => {
      let sentFast;
      do {
        sentFast = this.quoteFast;
        await this.request('/quote-mode',{intervalMs:sentFast ? 50 : 100});
      } while (!this.closed && sentFast !== this.quoteFast);
    })().finally(() => { this.quoteModePending=null; });
    return this.quoteModePending;
  }
  async snapshot(symbol) {
    const brokerSymbol = this.brokerSymbol(symbol);
    this.ensureQuoteStream();
    const cached = this.snapshots.get(brokerSymbol);
    if (cached && Date.now()-cached.at < 500) return cached.data;
    if (!this.snapshotInflight.has(brokerSymbol)) {
      const task = this.request(`/snapshot?symbol=${encodeURIComponent(brokerSymbol)}`)
        .then(data => {
          if (brokerSymbol === 'XAUUSD') {
            const streamed = this.snapshots.get(brokerSymbol);
            if (streamed && Date.now()-streamed.at < 500) return streamed.data;
            const at = Date.now();
            const {nativeCapturedAt, nativeAgeMs} = data.quote || {};
            const captureAge = at - nativeCapturedAt;
            if (String(data.account) !== String(this.config.account) || data.server !== this.config.server
                || data.symbol !== brokerSymbol || !validBidAsk(data.quote)
                || !Number.isFinite(captureAge) || Math.abs(captureAge) > MAX_QUOTE_CAPTURE_AGE_MS
                || !Number.isFinite(nativeAgeMs) || nativeAgeMs < -250 || nativeAgeMs > 1000
                || Math.max(0, captureAge) + nativeAgeMs > MAX_QUOTE_CAPTURE_AGE_MS)
              throw Error('Нет подтверждённой свежей котировки XAUUSD');
            this.snapshots.set(brokerSymbol, {data,at});
            this.eventBus.emit('quote:updated',{symbol:brokerSymbol,quote:data.quote,metadata:data.metadata,at});
            return data;
          }
          this.retryQuoteStreamOnSnapshot(brokerSymbol, data);
          return data;
        })
        .finally(() => this.snapshotInflight.delete(brokerSymbol));
      this.snapshotInflight.set(brokerSymbol,task);
    }
    return this.snapshotInflight.get(brokerSymbol);
  }
  retryQuoteStreamOnSnapshot(symbol, data) {
    if (this.closed || this.config.routePrefix || this.streamRequest || !this.streamTimer || this.streamSnapshotRetryUsed) return;
    if (Number(data?.account) !== Number(this.config.account) || data.server !== this.config.server
        || data.symbol !== symbol || !validBidAsk(data.quote)) return;
    const {nativeCapturedAt, nativeAgeMs} = data.quote;
    if (!Number.isFinite(nativeCapturedAt) || !Number.isFinite(nativeAgeMs)) return;
    const captureAgeMs = Date.now() - nativeCapturedAt;
    // Match the VPS native quote freshness range and allow for time in transit.
    if (Math.abs(captureAgeMs) > MAX_QUOTE_CAPTURE_AGE_MS || nativeAgeMs < -250 || nativeAgeMs > 1000
        || Math.max(0, captureAgeMs) + nativeAgeMs > MAX_QUOTE_CAPTURE_AGE_MS) return;

    // One early attempt per outage. A successful GET can coexist with a failed
    // stream endpoint, so later reads keep the normal backoff until a live frame.
    this.streamSnapshotRetryUsed = true;
    clearTimeout(this.streamTimer);
    this.streamTimer = null;
    this.ensureQuoteStream();
    this.recordQuoteStream('reconnecting', 'fresh-snapshot', {symbol, captureAgeMs, nativeAgeMs});
  }
  async getQuote(symbol) {
    const data = await this.snapshot(symbol);
    const cached = this.snapshots.get(this.brokerSymbol(symbol));
    return {...data.quote, receivedAt:cached?.data === data ? cached.at : Date.now()};
  }
  async getInstrumentMetadata(symbol) { return (await this.snapshot(symbol)).metadata; }
  async armChunkEntry(plan,options={}) { return require('./chunkEntryClient').armChunkEntry(this,plan,options); }
  async stopChunkEntry(entryId,options) { return require('./chunkEntryClient').stopChunkEntry(this,entryId,options); }
  async continueChunkEntry(entryId,account,options) { return require('./chunkEntryClient').continueChunkEntry(this,entryId,account,options); }
  async listChunkEntries(visible,preferredId) { return require('./chunkEntryClient').listChunkEntries(this,visible,preferredId); }
  async placeOrder(order) {
    if(this.connectionRestarting || this.accountEnrollmentBusy) return {status:'rejected',provider:this.provider,reason:'Подключение обновляется. Дождись готовности счетов'};
    let submitted = false;
    try {
      const symbol = this.brokerSymbol(order.symbol);
      const tick = Number(order.tickSize), entry = Number(order.price), qty = Number(order.qty);
      const sl = Number(order.sl) * tick, tp = Number(order.tp) * tick;
      if (!['buy','sell'].includes(order.side) || !['market','limit','stop'].includes(order.type) || ![tick,entry,qty,sl].every(v => Number.isFinite(v) && v > 0)) return { status:'rejected',provider:this.provider,reason:'Неверные параметры MT5' };
      const direction = order.side === 'buy' ? 1 : -1;
      const copies=followers(this.config).filter(row=>row.enabled);
      const excludePrimary=!this.config.routePrefix && this.config.primaryTradingEnabled===false;
      if(excludePrimary) {
        const {FOLLOWERS_ONLY_CAPABILITY,NO_TRADING_ACCOUNTS}=require('./entryAdmission');
        if(!copies.length)throw Error(NO_TRADING_ACCOUNTS);
        if(!this.capabilities.includes(FOLLOWERS_ONLY_CAPABILITY))throw Error('Для входа без основного счёта обнови VPS');
      }
      if(copies.some(row=>row.riskPercent!=null))throw Error('Риск от баланса поддерживается в БМЛ/СМЛ');
      const request = {
        id: order.meta?.requestId || randomUUID(), symbol, side:order.side, type:order.type,
        volume:qty, price:entry, sl:entry-direction*sl,
        tp: Number.isFinite(tp) && tp > 0 ? entry+direction*tp : 0,
        cid:order.meta?.cid || '', expiresAt:Date.now()+(copies.length ? 3000 : 2000)
      };
      if (copies.length) {
        if (this.capabilities.includes('scaled-accounts')) request.mirrorAccounts=copies.map(({account,multiplier})=>({account,multiplier}));
        else if (copies.length===1 && copies[0].multiplier===1) request.mirrorAccount=copies[0].account;
        else throw Error('Обновите приёмник VPS для коэффициентов лота');
      }
      const deadline=require('./timeExit').deadlineForNewTrade(this.config);
      if (deadline) {
        if (!this.capabilities.includes('time-exit')) throw Error('Для закрытия по времени обновите приёмник VPS');
        Object.assign(request,deadline);
      }
      submitted = true;
      const macBeforeSendMs = Number.isFinite(order.meta?.clickAt) ? Math.max(0,Date.now()-order.meta.clickAt) : undefined;
      const response = await this.request(excludePrimary ? '/place-followers' : '/place', request, {execution:true});
      const { result } = response;
      if (!result || !['ok','rejected','unknown'].includes(result.status)) throw Error('MT5 VPS: некорректное подтверждение');
      if(excludePrimary && (result.accountResults || result.status==='ok')
        && Object.keys(result.accountResults || {}).sort().join(',')!==copies.map(row=>row.account).sort().join(','))
        throw Error('VPS не подтвердил выбранные торговые счета');
      return { ...result, provider:this.provider, timings:{...result.timings,server:response.serverTiming || result.timings?.server,
        transport:response.transportTiming,macBeforeSendMs,
        macClickToResultMs:Number.isFinite(order.meta?.clickAt) ? Math.max(0,Date.now()-order.meta.clickAt) : undefined} };
    } catch (error) { return { status:submitted ? 'unknown' : 'rejected',provider:this.provider,reason:error.message }; }
  }
  async listOpenOrders(symbol) {
    const orders = (await this.request('/orders')).orders;
    if (!Array.isArray(orders)) throw Error('MT5 VPS: некорректный список позиций');
    this.managementHasPositions = orders.some(row=>row.__isPosition);
    const current = new Map(orders.map(row => [String(row.ticket), row]));
    for (const row of orders) {
      const previous = this.knownOrders.get(String(row.ticket));
      if (row.__isPosition && (!previous?.__isPosition || previous.lots !== row.lots || previous.sl !== row.sl || previous.tp !== row.tp)) {
        this.emitLifecycle('position:opened', {provider:this.provider,ticket:row.ticket,order:row});
      }
    }
    for (const [ticket, row] of this.knownOrders) {
      if (!current.has(ticket)) this.emitLifecycle(row.__isPosition ? 'position:closed' : 'order:cancelled', {provider:this.provider,ticket});
    }
    this.knownOrders = current;
    return symbol ? orders.filter(row => row.symbol === this.brokerSymbol(symbol)) : orders;
  }
  async listOpenPositions(symbol) { return (await this.listOpenOrders(symbol)).filter(row => row.__isPosition); }
  async findTarget(ticket, symbol, position) {
    const rows = await this.listOpenOrders(symbol);
    const row = rows.find(x => String(x.ticket) === String(ticket) && x.__isPosition === position);
    if (!row) throw Error('Позиция или заявка уже отсутствует. Обнови список.');
    return row;
  }
  scheduleControlProof(id,delays=[100,250,500,1000,2000]) {
    const journal=this.commandJournal;
    const record=journal?.lookup?.().byId.get(id);
    if(this.closed || !record || !['entry-close','entry-partial-close','entry-protection'].includes(record.operation)
      || record.result?.status!=='unknown' || record.revokedBy)return;
    this.proofTimers ||= new Map();
    if(this.proofTimers.has(id) || this.proofTimers.size>=12)return;
    let attempt=0;
    const pending=()=>!this.closed && record.result?.status==='unknown' && !record.revokedBy;
    const next=()=>{
      if(!pending() || attempt>=delays.length){this.proofTimers.delete(id);return;}
      const timer=setTimeout(async()=>{
        try {
          if(!pending() || this.connectionRestarting || this.proofReading || this.inFlight.has(record.ticket))return;
          this.proofReading=id;
          await journal.reconcile(async key=>{
            const reply=await this.request('/receipt?id='+encodeURIComponent(key));
            if(!pending())return null;
            return this.validateCommandReceipt(key,reply.result);
          },{id});
          if(record.result.status!=='unknown'){
            this.managementSnapshot=null;this.managementStateView=null;
            this.recordQuoteStream('receipt','confirmed',{operation:record.operation,status:record.result.status,attempt});
          }
        } catch { /* Missing evidence leaves the persisted intent unresolved. */ }
        finally {
          if(this.proofReading===id)this.proofReading=null;
          next();
        }
      },delays[attempt++]);
      timer.unref?.();this.proofTimers.set(id,timer);
    };
    next();
  }
  validateCommandReceipt(id, result) {
    const record=this.commandJournal?.lookup?.().byId.get(id) || this.commandJournal?.records.find(row=>row.id===id);
    if(record?.operation==='entry-take'){
      if(!result || result.id!==id || result.entryId!==record.payload.entryId || !['ok','rejected','unknown'].includes(result.status))return null;
      if(result.status==='ok' && (result.rule?.entryId!==record.payload.entryId || result.rule?.symbol!==record.payload.symbol
        || Object.keys(result.rule?.accounts || {}).sort().join(',')!==[...record.payload.capturedAccounts].sort().join(',')
        || result.rule?.id!==(record.payload.operation==='arm'?id:record.payload.ruleId)))return null;
      return result;
    }
    if(!record || !['entry-protection','entry-close','entry-partial-close'].includes(record.operation))return result;
    if(!result || typeof result!=='object' || Array.isArray(result) || result.id!==id
      || result.entryId!==record.payload?.entryId || !['ok','rejected','unknown'].includes(result.status))return null;
    if(result.status==='ok') {
      const accounts=record.operation!=='entry-protection' ? record.payload.capturedAccounts
        : [record.payload.account,...(record.payload.mirrorAccounts || []).map(row=>row.account)];
      if(!Array.isArray(accounts) || !accounts.length || accounts.length>32
        || accounts.some(account=>typeof account!=='string' || !/^[1-9][0-9]{0,19}$/.test(account))
        || new Set(accounts).size!==accounts.length || !result.accountResults || Array.isArray(result.accountResults)
        || Object.keys(result.accountResults).length!==accounts.length
        || accounts.some(account=>result.accountResults[account]?.status!=='ok'))return null;
      if(record.operation==='entry-partial-close' && (result.closePercent!==record.payload.closePercent
        || accounts.some(account=>!Number.isFinite(result.accountResults[account].filledVolume)
          || result.accountResults[account].filledVolume<0 || !Number.isFinite(result.accountResults[account].remainingVolume)
          || result.accountResults[account].remainingVolume<0)))return null;
    }
    return result;
  }
  async command(operation, payload, {clickAt = Date.now(),preparation={}} = {}) {
    if(this.connectionRestarting || this.accountEnrollmentBusy) return {status:'rejected',provider:this.provider,reason:'Подключение обновляется. Дождись готовности счетов'};
    if (!Number.isFinite(clickAt) || Date.now()-clickAt<0 || Date.now()-clickAt>60000) clickAt=Date.now();
    const ticket = String(payload.ticket || '');
    if (!/^[1-9][0-9]{0,19}$/.test(ticket)) return {status:'rejected',provider:this.provider,reason:'Нужен номер конкретной позиции или заявки'};
    if (this.inFlight.has(ticket)) return {status:'unknown',provider:this.provider,reason:'Команда для этого номера уже выполняется'};
    this.inFlight.add(ticket);
    let submitted = false;
    try {
      const healthStarted=performance.now();
      const capabilityAge = Date.now()-this.capabilitiesAt;
      if (!this.capabilitiesAt || capabilityAge<0 || capabilityAge>15000) {
        const health=await this.health();
        this.capabilities=Array.isArray(health.capabilities) ? health.capabilities : [];
        this.capabilitiesAt=Date.now();
      }
      if (!this.capabilities.includes(operation)) return {status:'rejected',provider:this.provider,reason:'Приёмник VPS требует обновления для управления позициями'};
      preparation.healthReadMs=Number((performance.now()-healthStarted).toFixed(2));
      const receiptStarted=performance.now();
      if (this.commandJournal) await this.commandJournal.reconcile(async id => this.validateCommandReceipt(id,(await this.request(`/receipt?id=${encodeURIComponent(id)}`)).result),{ticket});
      preparation.receiptReadMs=Number((performance.now()-receiptStarted).toFixed(2));
      const request = {...payload,ticket,id:payload.id || randomUUID(),symbol:this.brokerSymbol(payload.symbol),expiresAt:Date.now()+2000};
      let journalStarted;
      const send = async () => {
        preparation.journalBeforeSendMs=Number((performance.now()-journalStarted).toFixed(2));
        const macBeforeSendMs = Math.max(0,Date.now()-clickAt);
        const response = await this.request('/' + operation, request, {execution:true});
        const {result} = response;
        if (!result || !['ok','rejected','unknown'].includes(result.status)) throw Error('MT5 VPS: некорректное подтверждение команды');
        this.managementSnapshot = null; this.managementStateView=null; // A command may have changed the displayed volume or protection.
        return {...result,timings:{...result.timings,server:response.serverTiming || result.timings?.server,transport:response.transportTiming,
          ...preparation,macBeforeSendMs,macClickToResultMs:Math.max(0,Date.now()-clickAt)}};
      };
      let result;
      submitted = true;
      journalStarted=performance.now();
      if (this.commandJournal) result = await this.commandJournal.run(operation, request, send);
      else { try { result = await send(); } catch (error) { result = {status:'unknown',reason:error.message}; } }
      this.managementSnapshot = null; this.managementStateView=null;
      return {...result,provider:this.provider};
    } catch (error) { return {status:submitted ? 'unknown' : 'rejected',provider:this.provider,reason:error.message}; }
    finally { this.inFlight.delete(ticket); }
  }
  async cancelOrder(ticket, symbol) {
    try {
      // Author cancel controls can also target a filled position. Resolve its kind first.
      const rows = await this.listOpenOrders(symbol);
      const row = rows.find(x => String(x.ticket) === String(ticket));
      if (!row) throw Error('Заявка или позиция уже отсутствует');
      if (row.__isPosition) return this.closePosition(row);
      return this.cancelPendingOrder(ticket, row.symbol);
    } catch (error) { return {status:'rejected',provider:this.provider,reason:error.message}; }
  }
  async cancelPendingOrder(ticket, symbol, singleAccount = false, clickAt) {
    try {
      const row = await this.findManagementTarget({ticket,symbol},false);
      const result = await this.command('cancel', {ticket:String(ticket),symbol:row.symbol,...this.mirrorTarget(row,singleAccount)},{clickAt});
      if (result.status === 'ok') this.emitLifecycle('order:cancelled',{provider:this.provider,ticket:String(ticket)});
      return result;
    } catch (error) { return {status:'rejected',provider:this.provider,reason:error.message}; }
  }
  async closePosition(position, _reason, volume, percent, preparation={}) {
    try {
      const lookupStarted=performance.now();
      const row = await this.findManagementTarget(position,true);
      preparation={...preparation,targetLookupMs:Number((performance.now()-lookupStarted).toFixed(2))};
      const qty = percent===undefined ? (volume === undefined ? Number(row.lots) : Number(volume)) : percentVolume(row,percent);
      if (!Number.isFinite(qty) || qty <= 0 || qty > Number(row.lots)+1e-8) throw Error('Неверный объём закрытия в лотах');
      // A manual row comes from the displayed snapshot; do not silently close a changed position.
      const expected = position.lots === undefined ? Number(row.lots) : Number(position.lots);
      const result = await this.command('close', {ticket:String(row.ticket),symbol:row.symbol,volume:qty,expectedVolume:expected,
        ...(percent===undefined ? {} : {closePercent:Number(percent)}),...this.mirrorTarget(row,position.singleAccount)},{clickAt:position.clickAt,preparation});
      if (result.status === 'ok' && Math.abs(qty-Number(row.lots)) < 1e-8) this.emitLifecycle('position:closed',{provider:this.provider,ticket:String(row.ticket)});
      return result;
    } catch (error) { return {status:'rejected',provider:this.provider,reason:error.message}; }
  }
  async modifyOrder(target, changes) {
    try {
      if(isEntryPlanRow(target))return this.modifyEntryProtection(target,changes,{account:String(this.config.account)});
      const row = await this.findManagementTarget(target,target.__isPosition === true);
      if(isEntryPlanRow(row))throw Error('Эта позиция входит в набор БМЛ/СМЛ. Обнови список и выбери изменение защиты всего набора.');
      const values = {};
      for (const key of ['sl','tp','price']) if (Object.hasOwn(changes,key)) {
        const value = Number(changes[key]);
        if (changes[key] === '' || !Number.isFinite(value) || value < 0 || (key === 'price' && value === 0)) throw Error('Неверная цена ' + key.toUpperCase());
        values[key] = value;
      }
      if (!Object.keys(values).length) throw Error('Нет изменений');
      return this.command('modify',{ticket:String(row.ticket),symbol:row.symbol,target:row.__isPosition ? 'position' : 'order',...values,...this.mirrorTarget(row,target.singleAccount)},{clickAt:target.clickAt});
    } catch (error) { return {status:'rejected',provider:this.provider,reason:error.message}; }
  }
  async modifyEntryProtection(target, changes = {}, {account=String(this.config.account),operation='modify'} = {}) {
    let submitted=false,scope,ownsScope=false,request;
    const preparationStarted=performance.now(),preparation={};
    const clickAt=Number.isFinite(target?.clickAt) && Date.now()-target.clickAt>=0 && Date.now()-target.clickAt<=60000 ? target.clickAt : Date.now();
    try {
      if(this.config.routePrefix)throw Error('Общий стоп и тейк БМЛ/СМЛ отправляются через основной приёмник VPS.');
      const fast=this.capabilities.includes(EXACT_PROTECTION_CAPABILITY);
      if(this.closed || !fast && this.connectionRestarting || this.accountEnrollmentBusy)throw Error('Подключение обновляется. Дождись готовности счетов.');
      if(!this.commandJournal)throw Error('Не подключён журнал команд защиты БМЛ/СМЛ.');
      const captured=entryPlanMetadata(target),selected=String(account);
      if(!['modify','breakeven'].includes(operation))throw Error('Неизвестное изменение защиты набора БМЛ/СМЛ.');
      scope=`entry:${captured.id}`;
      if(this.inFlight.has(scope))return {status:'unknown',provider:this.provider,reason:'Команда для всего набора БМЛ/СМЛ уже выполняется.'};
      this.inFlight.add(scope);
      ownsScope=true;
      // Always resolve ownership again on the primary transport, including a
      // separately selected follower. Renderer data never selects the tickets.
      const state=fast ? this.managementStateView || this.protectionDispatchState : await this.managementState({maxAgeMs:-1});
      if(!state)throw Error('Нет подтверждённых данных набора. Обнови список.');
      preparation.managementSource=fast?'exact-parent-vps-proof':'fresh-read';
      const primary=state.accountStates?.[String(this.config.account)] || state;
      if(!fast && !primary.connected || !primary.capabilities?.includes(ENTRY_PROTECTION_CAPABILITY))throw Error('Обнови и подключи основной приёмник VPS для защиты БМЛ/СМЛ.');
      const view=state.accountStates?.[selected] || (String(state.account)===selected ? state : null);
      if(!view || view.server!==this.config.server || String(view.account)!==selected
        || !fast && (!view.connected || view.evidenceReady===false || !Array.isArray(view.orders)))throw Error('Нет подтверждённых данных выбранного счёта MT5.');
      if(fast)this.rememberProtectionDispatch(state);
      const row=fast ? target : view.orders.find(row=>String(row.ticket)===String(target.ticket) && row.symbol===this.brokerSymbol(target.symbol) && row.__isPosition===target.__isPosition);
      if(!row)throw Error('Выбранная позиция или заявка уже отсутствует. Обнови список.');
      const plan=entryPlanMetadata(row);
      const independent=independentControls(plan,primary.capabilities);
      if(plan.id!==captured.id || plan.side!==captured.side || JSON.stringify(plan.accounts)!==JSON.stringify(captured.accounts))throw Error('Принадлежность позиции набору БМЛ/СМЛ изменилась. Обнови список.');
      const proofStarted=performance.now();
      if(this.commandJournal)await this.commandJournal.reconcile(async id=>this.validateCommandReceipt(id,(await this.request(`/receipt?id=${encodeURIComponent(id)}`)).result),{ticket:scope,skipIndependentEntryControls:independent});
      preparation.receiptReconciliationMs=Number((performance.now()-proofStarted).toFixed(3));
      if(this.commandJournal.records.some(command=>command.ticket===scope && command.result?.status==='unknown'
        && !(independent && isIndependentEntryControl(command))))return {status:'unknown',provider:this.provider,reason:'Есть неподтверждённая команда для всего набора БМЛ/СМЛ. Повтор заблокирован.'};
      const blocked=(fast ? exactEntryProtectionBlock : entryProtectionBlock)({row,account:selected,linked:target.singleAccount!==true,capabilities:fast?this.capabilities:view.capabilities,
        commands:this.commandJournal?.records || [],accountStates:state.accountStates || {[selected]:view}});
      if(blocked)throw Error(blocked);
      const values={};
      for(const key of Object.keys(changes)) {
        if(!['sl','tp'].includes(key) || operation==='breakeven' && key==='sl')throw Error('Для всего набора допустимы только стоп и тейк; стоп во вход считает VPS.');
        const value=Number(changes[key]);
        if(typeof changes[key]!=='number' && typeof changes[key]!=='string' || String(changes[key]).trim()==='' || !Number.isFinite(value) || value<0 || key==='sl' && value===0)throw Error('Неверная цена '+key.toUpperCase());
        values[key]=value;
      }
      if(operation==='modify' && !Object.keys(values).length)throw Error('Нет изменений стопа или тейка.');
      request={id:randomUUID(),entryId:plan.id,symbol:row.symbol,operation,account:selected,...values,expiresAt:Date.now()+2000};
      if(fast) {
        if(row.__isPosition!==true || !/^[1-9][0-9]{0,19}$/.test(String(row.ticket))
          || ![row.lots,row.open_price,row.sl].every(value=>Number.isFinite(value)&&value>0)
          || !Number.isFinite(row.tp) || row.tp<0)throw Error('Некорректная выбранная позиция набора.');
        request.capturedAccounts=[...captured.accounts];request.capturedSide=captured.side;
        request.capturedTarget={account:selected,ticket:String(row.ticket),volume:row.lots,fillPrice:row.open_price,sl:row.sl,tp:row.tp};
      }
      if(target.singleAccount!==true) {
        const mirrors=plan.accounts.filter(value=>value!==selected);
        if(mirrors.length)request.mirrorAccounts=mirrors.map(account=>({account}));
      }
      // Independent account engines retain their own unresolved-send guards.
      // A new user intent must reach each healthy account, even when a peer
      // failed. Legacy whole-parent commands retain the original barrier.
      const send=async(journalTiming)=>{
        const macBeforeSendMs=Math.max(0,Date.now()-clickAt);
        preparation.totalMs=Number((performance.now()-preparationStarted).toFixed(3));
        preparation.journalMs=journalTiming?.journalTotalMs;
        const response=await this.request('/entry-plan-protection',request,{execution:true});
        const result=response.result;
        if(!result || result.id!==request.id || result.entryId!==plan.id || !['ok','rejected','unknown'].includes(result.status))throw Error('VPS не подтвердил команду защиты всего набора.');
        const accounts=[selected,...(request.mirrorAccounts || []).map(row=>row.account)];
        if(result.status==='ok' && (Object.keys(result.accountResults || {}).length!==accounts.length
          || accounts.some(value=>result.accountResults?.[value]?.status!=='ok')))throw Error('VPS не подтвердил защиту на всех выбранных счетах.');
        const entry=controlEntry(response.entry,result,{id:plan.id,symbol:row.symbol,side:plan.side,accounts:plan.accounts},'entry-protection');
        return {...result,...(entry ? {entry} : {}),timings:{...result.timings,server:response.serverTiming || result.timings?.server,transport:response.transportTiming,
          macBeforeSendMs,macClickToResultMs:Math.max(0,Date.now()-clickAt),macPreparation:{...preparation}}};
      };
      submitted=true;
      const result=this.commandJournal ? await this.commandJournal.run('entry-protection',{...request,ticket:scope,...(independent ? {independentAccountControls:true} : {})},send)
        : await send();
      if(result.status==='unknown')this.scheduleControlProof(request.id);
      this.managementSnapshot=null;this.managementStateView=null;
      if(result.entry)require('./entryLifecycle').rememberEntry(this,result.entry);
      return {id:request.id,entryId:plan.id,...result,provider:this.provider};
    } catch(error) {
      if(submitted){this.managementSnapshot=null;this.managementStateView=null;}
      return {status:submitted?'unknown':'rejected',...(submitted && request ? {id:request.id,entryId:request.entryId} : {}),provider:this.provider,reason:error.message};
    } finally {if(ownsScope)this.inFlight.delete(scope);}
  }
  async closeEntryPosition(entry, {clickAt=Date.now(),closePercent} = {}) {
    let scope,ownsScope=false,submitted=false;
    const preparationStarted=performance.now(),preparation={};
    try {
      if(this.config.routePrefix || this.closed || this.connectionRestarting || this.accountEnrollmentBusy)throw Error('Дождись готовности основного приёмника VPS.');
      if(!this.commandJournal)throw Error('Не подключён журнал команд БМЛ/СМЛ.');
      const partial=closePercent!==undefined,operation=partial?'entry-partial-close':'entry-close';
      if(partial && (!Number.isFinite(closePercent) || closePercent<=0 || closePercent>=100))throw Error('Процент закрытия набора должен быть больше 0 и меньше 100.');
      if(partial && !this.capabilities.includes(PARENT_PARTIAL_CAPABILITY))throw Error('Обнови приёмник VPS для закрытия части всего набора на связанных счетах.');
      if(!entry || typeof entry.id!=='string' || !/^[A-Za-z0-9_.:-]{1,100}$/.test(entry.id))throw Error('Нет номера всего набора БМЛ/СМЛ.');
      scope=`entry:${entry.id}`;
      if(this.inFlight.has(scope))return {status:'unknown',provider:this.provider,reason:'Команда для всего набора БМЛ/СМЛ уже выполняется.'};
      this.inFlight.add(scope);ownsScope=true;
      const managementStarted=performance.now();
      let context;
      const now=Date.now(),age=now-Number(this.managementStateAt || 0);
      if(this.capabilities.includes(EXACT_CLOSE_CAPABILITY)) {
        // Only authenticated backend state chooses the captured accounts.
        // The VPS proves current ownership/remaining volume after draining
        // acquisition; an unrelated UI snapshot is not a close prerequisite.
        let parent=this.chunkLifecycleEntries?.get(entry.id)
          || this.managementStateView?.entryPlans?.find(row=>row.id===entry.id);
        if(!parent) {
          const response=await this.request('/entry-plan?id='+encodeURIComponent(entry.id));
          if(String(response.account)!==String(this.config.account) || response.server!==this.config.server
            || !response.capabilities?.includes(EXACT_CLOSE_CAPABILITY))throw Error('VPS не подтвердил точный протокол закрытия набора.');
          parent=response.entry;
        }
        const accounts=accountIds(parent);
        if(!parent || parent.id!==entry.id || parent.symbol!==this.brokerSymbol(entry.symbol)
          || parent.executionPolicy!=='hybrid-market-limit-v1' || !['buy','sell'].includes(parent.side)
          || !accounts || !accounts.includes(String(this.config.account)))throw Error('Не подтверждены исходный набор и состав счетов закрытия.');
        context={parent,accounts};preparation.managementSource='exact-parent-vps-proof';
      }
      if(!context && this.managementStateView && age>=0 && age<=1000) {
        // Reuse only a recent authenticated native proof for this exact parent.
        // The VPS still drains lanes and rechecks ownership, remaining volume
        // and every account before closing; no order is sent from this view.
        const state=managementFreshness(this.managementStateView,this.managementStateAt,now);
        try {
          const candidate=entryCloseContext(state,entry,this.brokerSymbol(entry.symbol),this.config);
          if([String(this.config.account),...candidate.accounts].every(account=>{
            const view=state.accountStates?.[account];
            return Number.isFinite(view?.checkedAt) && now-view.checkedAt>=-250 && now-view.checkedAt<=1000;
          })) {
            context=candidate;preparation.managementSource='recent-native-proof';
            preparation.managementAgeMs=age;
          }
        } catch { /* An incomplete view must take the original fresh-read path. */ }
      }
      if(!context) {
        const state=await this.managementState({maxAgeMs:-1});
        context=entryCloseContext(state,entry,this.brokerSymbol(entry.symbol),this.config);
        preparation.managementSource='fresh-read';
      }
      preparation.managementReadMs=Number((performance.now()-managementStarted).toFixed(3));
      const {parent,accounts}=context;
      const independent=parent.accountExecution==='independent-v5' && this.capabilities.includes(ACCOUNT_CONTROL_CAPABILITY);
      const reconciliationStarted=performance.now();
      // The VPS blocks unresolved account-level controls on their own lanes.
      // An older independent receipt can be reconciled by the normal background read.
      await this.commandJournal.reconcile(async id=>this.validateCommandReceipt(id,(await this.request(`/receipt?id=${encodeURIComponent(id)}`)).result),
        {ticket:scope,skipIndependentEntryControls:independent});
      preparation.receiptReconciliationMs=Number((performance.now()-reconciliationStarted).toFixed(3));
      if(this.commandJournal.records.some(command=>command.ticket===scope && command.result?.status==='unknown'
        && !(independent && isIndependentEntryControl(command))))return {status:'unknown',provider:this.provider,reason:'Есть неподтверждённая команда для всего набора БМЛ/СМЛ. Повтор заблокирован.'};
      if(!Number.isFinite(clickAt) || Date.now()-clickAt<0 || Date.now()-clickAt>60000)clickAt=Date.now();
      const request={id:randomUUID(),entryId:parent.id,symbol:parent.symbol,expiresAt:Date.now()+2000};
      if(partial)request.closePercent=closePercent;
      submitted=true;
      const journalStarted=performance.now();
      const result=await this.commandJournal.run(operation,{...request,ticket:scope,capturedAccounts:accounts,...(independent ? {independentAccountControls:true} : {})},async journalTiming=>{
        const macBeforeSendMs=Math.max(0,Date.now()-clickAt);
        preparation.journalBeforeSendMs=Number((performance.now()-journalStarted).toFixed(3));
        if(journalTiming)Object.assign(preparation,journalTiming);
        preparation.totalMs=Number((performance.now()-preparationStarted).toFixed(3));
        const response=await this.request('/entry-plan-close',request,{execution:true}),value=response.result;
        if(!value || value.id!==request.id || value.entryId!==parent.id || !['ok','rejected','unknown'].includes(value.status)
          || value.status==='ok' && (Object.keys(value.accountResults || {}).length!==accounts.length || accounts.some(account=>value.accountResults?.[account]?.status!=='ok')))throw Error('VPS не подтвердил закрытие всего набора БМЛ/СМЛ.');
        if(partial && (value.closePercent!==closePercent || value.status==='ok' && accounts.some(account=>{
          const result=value.accountResults[account];
          return !Number.isFinite(result.filledVolume) || result.filledVolume<0 || !Number.isFinite(result.remainingVolume) || result.remainingVolume<0;
        })))throw Error('VPS не подтвердил точный процент и остатки каждого счёта.');
        const entry=controlEntry(response.entry,value,{id:parent.id,symbol:parent.symbol,side:parent.side,accounts},operation);
        return {...value,...(entry ? {entry} : {}),timings:{...value.timings,server:response.serverTiming || value.timings?.server,transport:response.transportTiming,
          macBeforeSendMs,macClickToResultMs:Math.max(0,Date.now()-clickAt),macPreparation:{...preparation}}};
      });
      if(result.status==='unknown')this.scheduleControlProof(request.id);
      this.managementSnapshot=null;this.managementStateView=null;
      if(result.entry)require('./entryLifecycle').rememberEntry(this,result.entry);
      return {...result,provider:this.provider};
    } catch(error) {
      if(submitted){this.managementSnapshot=null;this.managementStateView=null;}
      return {status:submitted?'unknown':'rejected',provider:this.provider,reason:error.message};
    } finally {if(ownsScope)this.inFlight.delete(scope);}
  }
  mirrorTarget(row, singleAccount = row.singleAccount) {
    if (singleAccount || this.config.routePrefix) return {};
    return row.mirrorAccounts?.length ? {mirrorAccounts:row.mirrorAccounts.map(account=>({account:String(account)}))}
      : row.mirrorAccount ? {mirrorAccount:String(row.mirrorAccount)} : {};
  }
  async listCloseRules() { return (await this.request('/close-rules')).rules; }
  async configureParentTake(row, options) {
    let scope,submitted=false,owned=false;
    try{
      if(this.config.routePrefix || this.closed || this.connectionRestarting || this.accountEnrollmentBusy)throw Error('Дождись готовности основного приёмника VPS.');
      if(!this.capabilities.includes('entry-parent-partial-take-v1') || !this.commandJournal)throw Error('Обнови приёмник VPS для отдельного частичного тейка всего набора.');
      const plan=entryPlanMetadata(row),operation=options?.operation;
      scope=`entry:${plan.id}`;
      if(this.inFlight.has(scope))return {status:'unknown',reason:'Команда для этого набора уже выполняется.'};
      this.inFlight.add(scope);owned=true;
      const request={id:randomUUID(),entryId:plan.id,symbol:this.brokerSymbol(row.symbol),operation,expiresAt:Date.now()+3000};
      if(operation==='arm'){
        const targetPrice=Number(options.targetPrice),closePercent=Number(options.closePercent);
        if(!Number.isFinite(targetPrice) || targetPrice<=0 || !Number.isFinite(closePercent) || closePercent<=0 || closePercent>=100)throw Error('Проверь цену и процент частичного тейка.');
        Object.assign(request,{targetPrice,closePercent});
      }else if(operation==='cancel' && typeof options.ruleId==='string')request.ruleId=options.ruleId;
      else throw Error('Неверная команда частичного тейка.');
      await this.commandJournal.reconcile(async id=>this.validateCommandReceipt(id,(await this.request('/receipt?id='+encodeURIComponent(id))).result),{ticket:scope});
      submitted=true;
      const result=await this.commandJournal.run('entry-take',{...request,ticket:scope,capturedAccounts:plan.accounts},async()=>{
        const response=await this.request('/entry-parent-take',request,{execution:true});
        const result=this.validateCommandReceipt(request.id,response.result);
        if(!result)throw Error('VPS не подтвердил частичный тейк точного набора.');
        return result;
      });
      this.managementSnapshot=null;this.managementStateView=null;
      return result;
    }catch(error){return {status:submitted?'unknown':'rejected',reason:error.message};}
    finally{if(owned)this.inFlight.delete(scope);}
  }
  async schedulePartialClose(position, volume, targetPrice, comparison, percent) {
    try {
      const row = await this.findManagementTarget(position,true);
      const qty = percent===undefined ? Number(volume) : percentVolume(row,percent), price = Number(targetPrice);
      if (!Number.isFinite(qty) || qty <= 0 || qty >= Number(row.lots) || !Number.isFinite(price) || price <= 0 || !['gte','lte'].includes(comparison)) throw Error('Неверные условия частичного закрытия');
      return this.command('schedule-close',{ticket:String(row.ticket),symbol:row.symbol,volume:qty,
        expectedVolume:Number(position.lots ?? row.lots),targetPrice:price,comparison,
        ...(percent===undefined ? {} : {closePercent:Number(percent)}),...this.mirrorTarget(row,position.singleAccount)},{clickAt:position.clickAt});
    } catch (error) { return {status:'rejected',provider:this.provider,reason:error.message}; }
  }
  async cancelScheduledClose(position, ruleId) {
    return this.command('cancel-close',{ticket:String(position.ticket),symbol:position.symbol,ruleId,...this.mirrorTarget(position)},{clickAt:position.clickAt});
  }
  async getRiskPositionSnapshot(tracked) {
    const row = await this.findTarget(tracked.ticket, tracked.symbol, tracked.kind !== 'order');
    const metadata = await this.getInstrumentMetadata(row.symbol);
    return {symbol:row.symbol,side:row.type,qty:Number(row.lots),entryPrice:row.open_price,
      currentPrice:row.currentPrice,stopLossPrice:row.sl,unrealizedPnl:row.pnl,...metadata};
  }
}
module.exports = { MT5VPSAdapter, isIndex };
