const test=require('node:test');
const assert=require('node:assert/strict');
const https=require('node:https');
const {EventEmitter}=require('node:events');
const {monitorRoutes}=require('../payload/src/app/services/mt5-vps/tunnelRecovery');
const {MT5VPSAdapter}=require('../payload/src/app/services/mt5-vps/client');
const {CommandJournal}=require('../payload/src/app/services/mt5-vps/commandJournal');
const {managementFreshness}=require('../payload/src/app/services/mt5-vps/managementFreshness');
const cfg={account:1,server:'fixture',enabled:true,endpoint:'https://fixture.invalid:9443',
  token:'validation-only',caFile:__filename,clientCertFile:__filename,clientKey:'validation-only',connectAddress:'127.0.0.1'};

test('one live fallback stream returns only after a successful quote-path probe',async t=>{
  const a=new MT5VPSAdapter(cfg);a.splitQuotes=true;a.quoteFallback=true;t.after(()=>a.close());
  const ports=[],timers=[];
  const original=setTimeout;
  t.mock.method(global,'setTimeout',(fn,ms,...args)=>{
    if([0,10000,15000].includes(ms)){timers.push(fn);return {unref(){}};}
    return original(fn,ms,...args);
  });
  let probes=0;
  a.request=async(route,payload,options)=>{
    assert.equal(route,'/health');assert.equal(payload,undefined);assert.equal(options.quoteProbe,true);
    if(!probes++)throw Error('offline');
    return {account:1};
  };
  t.mock.method(https,'request',(url,opts,cb)=>{
    ports.push(url.port);
    const request=new EventEmitter();
    request.destroy=()=>{request.destroyed=true;request.emit('close');};
    request.end=()=>{
      const response=Object.assign(new EventEmitter(),{statusCode:200,setEncoding(){}});
      cb(response);
      response.emit('data',JSON.stringify({account:1,server:'fixture',capturedAt:Date.now(),
        snapshots:{USTEC:{symbol:'USTEC',account:1,server:'fixture',quote:{bid:100,ask:101}}}})+'\n');
    };
    return request;
  });
  a.config.ustecSymbol='USTEC';a.ensureQuoteStream();
  await timers.shift()();assert.equal(a.streamRequest.destroyed,undefined);
  await timers.shift()();assert.equal(a.streamRequest,null);
  timers.shift()();assert.deepEqual(ports,['9443','19446']);assert.equal(a.streamDiagnostics.quoteRoute,'dedicated');
  a.close();
});

test('checking and stale data never turn into ready evidence',()=>{
  const pending=managementFreshness({connected:null,connectionState:'checking',snapshotAgeMs:1,evidenceReady:true},100,101);
  assert.equal(pending.connected,null);
  assert.equal(pending.evidenceReady,false);
  const stale=managementFreshness({connected:true,evidenceReady:true,checkedAt:1},2,3000);
  assert.equal(stale.connectionState,'stale');
  assert.equal(stale.evidenceReady,false);
});

test('recovery isolates channels, rate limits and rechecks writes after validation',async()=>{
  const calls=[],adapter={recordQuoteStream(){}};
  let now=10000,busy=true;
  const monitor=monitorRoutes(adapter,{async reconnect(_,route,guard){
    if(route==='primary' && now===20000)adapter.pendingWrites=1;
    if(guard())calls.push(route);
  }},()=>busy,()=>now);
  for(const time of [10000,14000,18000]){
    now=time;await monitor('primary',false);await monitor('quotes',false);
  }
  assert.deepEqual(calls,['quotes']);
  busy=false;now=20000;await monitor('primary',false);
  assert.deepEqual(calls,['quotes']);
  adapter.pendingWrites=0;now=81000;await monitor('primary',false);
  now+=4000;await monitor('primary',false);
  assert.deepEqual(calls,['quotes','primary']);assert.equal(adapter.primaryResetting,false);
  await monitor('reads',false);assert.equal(adapter.readFallbackUntil,now+10000);
});

test('bulk GET traffic uses reads, execution stays on primary, quote probe is GET only',async t=>{
  const a=new MT5VPSAdapter(cfg);a.splitReads=a.splitQuotes=true;t.after(()=>a.close());
  const calls=[];
  t.mock.method(https,'request',(url,opts,cb)=>{
    calls.push([url.port,opts.method,opts.servername]);
    const req=new EventEmitter();
    req.write=()=>{};req.destroy=()=>{};
    req.end=()=>queueMicrotask(()=>{
      const res=Object.assign(new EventEmitter(),{statusCode:200,headers:{},complete:true});
      cb(res);res.emit('data',Buffer.from(JSON.stringify({account:1,server:'fixture',result:{status:'ok'}})));
      res.emit('end');req.emit('close');
    });
    return req;
  });
  await a.request('/management?view=active');
  const result=await a.request('/entry-plan-close',{fixture:true},{execution:true});
  assert.ok(result.transportTiming.replyBytes>0);
  assert.ok(result.transportTiming.receiveMs>=0);
  assert.equal(a.pendingWrites,0);
  await a.request('/health',undefined,{quoteProbe:true});
  await assert.rejects(a.request('/entry-plan-close',{},{quoteProbe:true}));
  a.readFallbackUntil=Date.now()+10000;
  await a.request('/minute-bars');
  assert.deepEqual(calls.map(x=>x.slice(0,2)),[['19447','GET'],['9443','POST'],['19446','GET'],['9443','GET']]);
  assert.ok(calls.every(x=>x[2]==='fixture.invalid'));
});

for(const partial of [true,false])test('proof polling accepts exact '+(partial?'partial':'full')+' close without replay',async t=>{
  const a=new MT5VPSAdapter({enabled:false});t.after(()=>a.close());
  const record={id:'proof',ticket:'entry:x',operation:partial?'entry-partial-close':'entry-close',
    payload:{entryId:'x',capturedAccounts:['1','2'],...(partial?{closePercent:25}:{})},result:{status:'unknown'}};
  let saves=0,reads=0;
  a.commandJournal=Object.assign(Object.create(CommandJournal.prototype),{records:[record],save:async()=>{saves++;}});
  a.request=async(route,payload)=>{
    assert.equal(route,'/receipt?id=proof');assert.equal(payload,undefined);reads++;
    const outcome={status:'ok',filledVolume:1,remainingVolume:3};
    return {result:{id:'proof',entryId:'x',status:'ok',closePercent:25,
      accountResults:{1:outcome,...(reads===1?{}:{2:partial && reads===2?{status:'ok'}:outcome})}}};
  };
  a.scheduleControlProof('proof',[1,1,1,1]);a.scheduleControlProof('proof',[1]);
  for(let n=0;n<100 && a.proofTimers.size;n++)await new Promise(r=>setTimeout(r,5));
  assert.equal(reads,partial?3:2);assert.equal(saves,1);assert.equal(record.result.status,'ok');
});
