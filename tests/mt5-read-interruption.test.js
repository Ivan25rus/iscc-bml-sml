const test=require('node:test');
const assert=require('node:assert/strict');
const fs=require('fs');
const os=require('os');
const path=require('path');
const vm=require('vm');
const {EventEmitter}=require('events');
const {performance}=require('perf_hooks');
const {gzipSync}=require('zlib');
const {decodeReadGzip,MAX_REPLY_BYTES}=require('../payload/src/app/services/mt5-vps/readCompression');
const {MT5VPSAdapter}=require('../payload/src/app/services/mt5-vps/client');
const {CommandJournal}=require('../payload/src/app/services/mt5-vps/commandJournal');

const config={enabled:true,endpoint:'https://127.0.0.1:9443',token:'fixture-only',caFile:'fixture-only',
  account:900000002,server:'Example-MT5',ustecSymbol:'USTEC',spxSymbol:'SPX500',timeExit:{enabled:false,time:'15:00'}};
const envelope={account:900000002,server:'Example-MT5'};

// Exercise the actual request method with controllable network events and
// timers. No real broker, credentials or command endpoints are contacted.
function transportFixture(onResponse,{headers={}}={}) {
  const source=fs.readFileSync(path.join(__dirname,'../payload/src/app/services/mt5-vps/client.js'),'utf8');
  const method=source.slice(source.indexOf('  getAgents(tls)'),source.indexOf('  acceptQuoteFrame('));
  const timers=new Map(),requests=[],events=[];
  const https={Agent:class {destroy() {}},request:(url,options,callback)=>{
    const request=new EventEmitter(),record={url:new URL(url),options,request,body:'',destroyCalls:0};
    requests.push(record);request.destroyed=false;
    request.write=body=>{record.body+=body;};
    request.destroy=error=>{record.destroyCalls++;request.destroyed=true;if(error)request.emit('error',error);};
    request.end=()=>{
      const response=record.response=new EventEmitter();response.headers={...headers};response.statusCode=200;response.complete=false;
      response.resume=()=>{};callback(response);onResponse?.(record);
    };
    return request;
  }};
  const object=vm.runInNewContext('new (class {'+method+'})()',{https,Buffer,Date,performance,JSON,Number,Error,
    connectionURL:cfg=>new URL(cfg.endpoint),tlsOptions:()=>({}),
    decodeReadGzip,MAX_REPLY_BYTES,
    setTimeout:(fn,ms)=>{const timer={fn,ms,unref() {}};timers.set(timer,{fn,ms});return timer;},
    clearTimeout:timer=>timers.delete(timer)});
  Object.assign(object,{config:{...config},recordQuoteStream:(...args)=>events.push(args)});
  return {object,requests,timers,events};
}

function completeReply(record,value=envelope) {
  record.response.emit('data',Buffer.isBuffer(value) ? value : Buffer.from(JSON.stringify(value)));
  record.response.complete=true;record.response.emit('end');record.response.emit('close');
}

test('Compact controls preserve exact proofs and reject oversized inflated receipts without replay',async()=>{
  const trace='a'.repeat(32);
  for(const path of ['/entry-plan-close','/entry-plan-protection','/entry-parent-take']){
    const reply={...envelope,result:{id:'fixture',accountResults:{900000004:{status:'ok',remainingVolume:0.2}}}};
    const data=gzipSync(JSON.stringify(reply));
    const fixture=transportFixture(undefined,{headers:{'content-encoding':'gzip','x-iscc-timing':JSON.stringify({trace,responseBytes:data.length})}});
    const pending=fixture.object.request(path,{id:'fixture'},{execution:true});
    assert.equal(fixture.requests[0].options.headers['x-iscc-reply'],'compact-v1');
    completeReply(fixture.requests[0],data);
    const value=await pending;
    assert.deepEqual(value.result,reply.result);
    assert.equal(value.transportTiming.vps.trace,trace);
    const bad=fixture.object.request(path,{id:'other'},{execution:true});
    completeReply(fixture.requests[1],gzipSync(Buffer.alloc(1024*1024+1)));
    await assert.rejects(bad,/сжатый ответ/);
    assert.equal(fixture.requests.length,2);
  }
});

test('Execution monitor reports sustained delay and recovery without dispatching commands',()=>{
  const {object,events,requests}=transportFixture();
  for(const ms of [190,280,403,721,810,195])object.observeExecutionProbe(ms,'/entry-readiness');
  assert.deepEqual(events.map(x=>x[1]),['normal','elevated','degraded','sustained','normal']);
  assert.equal(object.executionLatency.streak,0);
  assert.equal(requests.length,0);
});

function sizedReply(bytes) {
  const paddingBytes=bytes-Buffer.byteLength(JSON.stringify({...envelope,padding:''}));
  const body=Buffer.from(JSON.stringify({...envelope,padding:'x'.repeat(paddingBytes)}));
  assert.equal(body.length,bytes);
  return body;
}

test('An aborted, errored or prematurely closed response rejects immediately once and clears both timers',async()=>{
  for(const terminal of ['aborted','error','close']) {
    const fixture=transportFixture(),promise=fixture.object.request('/management');
    const record=fixture.requests[0];
    record.response.emit('data',Buffer.from('{"account":900000002'));
    const rejected=assert.rejects(promise,/прерван|fixture connection reset/);
    record.response.emit(terminal,terminal==='error' ? Error('fixture connection reset') : undefined);
    // Real IncomingMessage emits several terminal events for a single reset.
    record.response.emit('aborted');record.response.emit('error',Error('late reset'));record.response.emit('close');
    record.request.emit('error',Error('late request reset'));record.response.emit('end');
    await rejected;
    assert.equal(record.destroyCalls,1,terminal+' destroys its transport only once');
    assert.equal(fixture.timers.size,0,'neither deadline nor slow-read diagnostic survives rejection');
    assert.equal(fixture.events.filter(([event])=>event==='read-complete').length,1);
    assert.equal(fixture.object.lastStatus.connected,false);assert.equal(fixture.requests.length,1);
  }
});

test('Complete identity and compressed responses survive normal close without destroying the reusable transport',async()=>{
  for(const encoding of ['identity','gzip']) {
    const fixture=transportFixture(undefined,{headers:{'content-encoding':encoding}}),promise=fixture.object.request('/management');
    const record=fixture.requests[0];
    const body=encoding==='gzip' ? require('zlib').gzipSync(Buffer.from(JSON.stringify(envelope))) : envelope;
    completeReply(record,body);const result=await promise;
    assert.equal(result.account,900000002);assert.equal(record.destroyCalls,0);
    assert.equal(fixture.timers.size,0);assert.equal(fixture.object.lastStatus.connected,true);
  }
});

test('Large management reads and the exact 4 MiB boundary decode with plain and gzip transport',async()=>{
  assert.equal(MAX_REPLY_BYTES,4*1024*1024);
  for(const bytes of [Math.floor(1.3*1024*1024),MAX_REPLY_BYTES])for(const encoding of ['identity','gzip']) {
    const fixture=transportFixture(undefined,{headers:{'content-encoding':encoding}});
    const promise=fixture.object.request('/management'),record=fixture.requests[0],body=sizedReply(bytes);
    completeReply(record,encoding==='gzip' ? gzipSync(body) : body);
    const result=await promise;
    assert.equal(result.account,envelope.account);assert.equal(result.server,envelope.server);
    assert.equal(Buffer.byteLength(JSON.stringify({...envelope,padding:result.padding})),bytes);
    assert.equal(record.options.method,'GET');assert.equal(fixture.requests.length,1);
    assert.equal(record.destroyCalls,0);assert.equal(fixture.timers.size,0);
  }
});

test('Read limits reject 4 MiB plus one byte on plain wire, gzip wire and decompressed gzip output',async()=>{
  const oversized=sizedReply(MAX_REPLY_BYTES+1);
  for(const [encoding,body] of [['identity',oversized],['gzip',Buffer.alloc(MAX_REPLY_BYTES+1)],['gzip',gzipSync(oversized)]]) {
    const fixture=transportFixture(undefined,{headers:{'content-encoding':encoding}}),promise=fixture.object.request('/management');
    const rejected=assert.rejects(promise,/большой.*ответ/),record=fixture.requests[0];
    completeReply(record,body);await rejected;
    assert.equal(record.destroyCalls,1);assert.equal(fixture.timers.size,0);
    assert.equal(fixture.requests.length,1);assert.equal(fixture.object.lastStatus.connected,false);
  }
});

test('Command replies retain the 1 MiB limit and reject compressed responses',async()=>{
  for(const [bytes,encoding] of [[1024*1024,'identity'],[1024*1024+1,'identity'],[100,'gzip']]) {
    const fixture=transportFixture(undefined,{headers:{'content-encoding':encoding}});
    const promise=fixture.object.request('/close',{id:'fixture-command'},{execution:true}),record=fixture.requests[0];
    const accepted=bytes===1024*1024;
    const rejected=accepted ? null : assert.rejects(promise,/большой ответ|Неподдерживаемое сжатие/);
    completeReply(record,encoding==='gzip' ? gzipSync(sizedReply(bytes)) : sizedReply(bytes));
    if(accepted)assert.equal((await promise).account,envelope.account);else await rejected;
    assert.equal(record.options.method,'POST');assert.equal(fixture.requests.length,1);
    assert.equal(record.destroyCalls,accepted ? 0 : 1);assert.equal(fixture.timers.size,0);
  }
});

test('A broken submitted trade stays unknown in its durable journal and is never resent after another click or restart',async t=>{
  const directory=fs.mkdtempSync(path.join(os.tmpdir(),'iscc-interrupted-command-'));
  t.after(()=>fs.rmSync(directory,{recursive:true,force:true}));
  const journalFile=path.join(directory,'journal.json');
  const fixture=transportFixture(record=>{
    if(record.options.method==='POST') {
      record.response.emit('data',Buffer.from('{"account":900000002'));
      record.response.emit('aborted');record.response.emit('error',Error('reset after submission'));record.response.emit('close');
    } else completeReply(record,{...envelope,result:null});
  });
  const adapter=()=>{
    const value=new MT5VPSAdapter(config);value.request=fixture.object.request;
    value.recordQuoteStream=(...args)=>fixture.events.push(args);
    value.commandJournal=new CommandJournal(journalFile);value.capabilities=['close'];value.capabilitiesAt=Date.now();
    return value;
  };
  const first=adapter(),payload={id:'interrupted-close',ticket:'71',symbol:'USTEC',volume:.1};
  t.after(()=>first.close());
  const result=await first.command('close',payload);
  assert.equal(result.status,'unknown');assert.match(result.reason,/прерван/);
  assert.equal((await first.command('close',payload)).status,'unknown');
  const restarted=adapter();t.after(()=>restarted.close());
  assert.equal((await restarted.command('close',payload)).status,'unknown');
  assert.equal(fixture.requests.filter(record=>record.options.method==='POST').length,1);
  assert.equal(fixture.requests.filter(record=>record.options.method==='GET').length,2,'later checks only query the receipt');
  assert.equal(new CommandJournal(journalFile).records[0].result.status,'unknown');
  assert.equal(fixture.timers.size,0);
});

test('A real verified TLS response truncated after its headers rejects promptly; the next read reconnects successfully', {timeout:10000},async t=>{
  const https=require('https'),{execFileSync}=require('child_process');
  const directory=fs.mkdtempSync(path.join(os.tmpdir(),'iscc-truncated-tls-'));
  t.after(()=>fs.rmSync(directory,{recursive:true,force:true}));
  const key=path.join(directory,'key.pem'),cert=path.join(directory,'cert.pem');
  execFileSync('openssl',['req','-x509','-newkey','rsa:2048','-nodes','-keyout',key,'-out',cert,
    '-days','1','-subj','/CN=127.0.0.1','-addext','subjectAltName=IP:127.0.0.1'],{stdio:'ignore'});
  let reads=0,posts=0;const sockets=new Set();
  const server=https.createServer({key:fs.readFileSync(key),cert:fs.readFileSync(cert)},(request,response)=>{
    if(request.method!=='GET')posts++;
    if(reads++===0) {
      response.writeHead(200,{'content-type':'application/json','content-length':1024});
      response.write('{"account":900000002');
      const timer=setTimeout(()=>response.socket?.destroy(),30);timer.unref();
      return;
    }
    const body=JSON.stringify(envelope);response.writeHead(200,{'content-length':Buffer.byteLength(body)});response.end(body);
  });
  server.on('secureConnection',socket=>{sockets.add(socket);socket.on('close',()=>sockets.delete(socket));});
  t.after(()=>{for(const socket of sockets)socket.destroy();server.close();});
  await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
  const adapter=new MT5VPSAdapter({...config,endpoint:`https://127.0.0.1:${server.address().port}`,caFile:cert});
  t.after(()=>adapter.close());
  const started=performance.now();await assert.rejects(adapter.request('/management'),/прерван|aborted|reset/);
  assert.ok(performance.now()-started<1500,'a known interruption does not wait for the 2500 ms read deadline');
  assert.equal((await adapter.request('/management')).account,900000002);
  assert.equal(reads,2);assert.equal(posts,0);assert.equal(adapter.lastStatus.connected,true);
});

test('An opening that fails before TLS is rejected durably, while a lost reply after dispatch stays unknown', {timeout:10000},async t=>{
  const https=require('https'),{execFileSync}=require('child_process');
  const directory=fs.mkdtempSync(path.join(os.tmpdir(),'iscc-arm-tls-'));
  t.after(()=>fs.rmSync(directory,{recursive:true,force:true}));
  const key=path.join(directory,'key.pem'),cert=path.join(directory,'cert.pem');
  execFileSync('openssl',['req','-x509','-newkey','rsa:2048','-nodes','-keyout',key,'-out',cert,
    '-days','1','-subj','/CN=127.0.0.1','-addext','subjectAltName=IP:127.0.0.1'],{stdio:'ignore'});
  let breakHandshake=true;
  const posts=[],sockets=new Set();
  const server=https.createServer({key:fs.readFileSync(key),cert:fs.readFileSync(cert)},async (request,response)=>{
    assert.equal(request.url,'/entry-plan');
    assert.equal(request.method,'POST');
    const chunks=[];
    for await(const chunk of request)chunks.push(chunk);
    const {id}=JSON.parse(Buffer.concat(chunks));
    posts.push(id);
    if(id==='lost-reply') {response.destroy();return;}
    response.end(JSON.stringify({...envelope,entry:{id,phase:'armed'}}));
  });
  server.prependListener('connection',socket=>{
    sockets.add(socket);socket.on('close',()=>sockets.delete(socket));
    if(breakHandshake)socket.destroy();
  });
  t.after(()=>{for(const socket of sockets)socket.destroy();server.close();});
  await new Promise((resolve,reject)=>{server.once('error',reject);server.listen(0,'127.0.0.1',resolve);});
  const adapter=new MT5VPSAdapter({...config,endpoint:`https://127.0.0.1:${server.address().port}`,caFile:cert,
    timeExit:{enabled:true,time:'15:00'}});
  t.after(()=>adapter.close());
  adapter.health=async()=>({...envelope,connected:true,tradingEnabled:true,capabilities:['chunked-breakout']});
  adapter.commandJournal=new CommandJournal(path.join(directory,'commands.json'));
  const plan={ticker:'USTEC',orderSide:'buy',referencePrice:25000,stopPrice:24990,tickSize:.01,
    totalQty:1,chunkVolume:.2,riskUsd:10,maxGap:2,level:25000};
  const arm=requestId=>adapter.armChunkEntry(plan,{requestId});
  const refused=await arm('failed-handshake');
  assert.equal(refused.status,'rejected');assert.match(refused.reason,/не отправлена/);
  assert.deepEqual(posts,[]);
  const journal=()=>new CommandJournal(adapter.commandJournal.file+'.entry-plans.json').records;
  assert.equal(journal()[0].result.status,'rejected');
  breakHandshake=false;
  assert.equal((await arm('failed-handshake')).status,'rejected');
  assert.equal((await arm('new-click')).status,'ok');
  assert.equal((await arm('lost-reply')).status,'unknown');
  assert.equal((await arm('lost-reply')).status,'unknown');
  assert.deepEqual(posts,['new-click','lost-reply']);
  assert.deepEqual(journal().map(row=>row.result.status),['rejected','ok','unknown']);
});
