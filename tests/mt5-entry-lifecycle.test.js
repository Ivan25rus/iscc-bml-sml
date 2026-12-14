const test=require('node:test');
const assert=require('node:assert/strict');
const {reconcileEntries,rememberEntry,unfilledEntryCanReset,entryWatch,closedSnapshotCanReplace}=require('../payload/src/app/services/mt5-vps/entryLifecycle');
function fixture(version=34) {
  const entry={id:'entry-1',symbol:'USTEC',phase:'completed',hasOpenPositions:true,positionsConfirmed:true,
    accounts:{900000002:{filledVolume:.8,targetVolume:.8},900000001:{filledVolume:.4,targetVolume:.4}},
    livePositions:[{account:'900000002',ticket:'71'},{account:'900000001',ticket:'81'}],
    children:[{id:'entry-1:c1',index:1,state:'confirmed',positions:{900000002:{ticket:'71',openingTicket:'61',volume:.8},900000001:{ticket:'81',openingTicket:'62',volume:.4}}}]};
  const state={version,entryPlans:[],accountStates:{}};
  for(const [account,ticket] of [['900000002','61'],['900000001','62']])state.accountStates[account]={connected:true,account,version,server:'broker',orders:[],openingStates:{[ticket]:{phase:'closed',positionId:account==='900000002'?'71':'81',exitReasons:[5]}}};
  const calls=[],requests=[];const adapter={config:{server:'broker',account:'900000002'},managementState:async options=>{calls.push(options);return state;},
    request:async route=>{requests.push(route);return {entry:adapter.exactEntry!==undefined ? adapter.exactEntry
      : {...entry,phase:'stopped',children:entry.children.map((child,index)=>({...child,id:entry.id+':h'+(index+1),index:index+1}))}};},
    placeOrder:()=>assert.fail('Never trade'),stopChunkEntry:()=>assert.fail('Never stop an entry')};
  return {adapter,entry,state,calls,requests};
}
test('A live completed entry needs no extra GET; after disappearance both exact broker exits retire it once',async()=>{
  const f=fixture();await reconcileEntries(f.adapter,[f.entry]);assert.equal(f.calls.length,0);
  const [closed]=await reconcileEntries(f.adapter,[]);
  assert.equal(closed.positionLifecycle,'closed');assert.equal(closed.hasOpenPositions,false);
  assert.deepEqual(f.calls[0],{maxAgeMs:0,watch:[{account:'900000001',ticket:'62',symbol:'USTEC'},{account:'900000002',ticket:'61',symbol:'USTEC'}]});
  assert.deepEqual(closed.closeDetails[900000002][0].exitReasons,[5]);
  await reconcileEntries(f.adapter,[]);assert.equal(f.calls.length,1,'Confirmed immutable exit is not polled again');
});
test('A present deferred acquisition status avoids extra account scans and never claims the position is closed',async()=>{
  const f=fixture(39);
  const active={...f.entry,executionPolicy:'hybrid-market-limit-v1',phase:'paused',lifecycleDeferred:true,
    positionsConfirmed:false,hasOpenPositions:undefined,livePositions:[],reconciliation:{status:'checking'}};
  const [result]=await reconcileEntries(f.adapter,[active]);
  assert.equal(f.calls.length,0);assert.equal(f.requests.length,0);
  assert.equal(result.positionsConfirmed,false);assert.equal(result.positionLifecycle,undefined);
  assert.equal(result.reconciliation.status,'checking');
});
test('A just-accepted plan missing from the compact list remains active when the exact journal confirms a quote wait',async()=>{
  const f=fixture(39);
  const entry={id:'entry-1',symbol:'SPX500',side:'buy',executionPolicy:'hybrid-market-limit-v1',
    accountExecution:'independent-v5',phase:'armed',children:[],lanePhases:{900000002:'armed',900000001:'armed'},
    accounts:{900000002:{targetVolume:0,filledVolume:0},900000001:{targetVolume:0,filledVolume:0}}};
  f.adapter.exactEntry={...entry,phase:'running',lanePhases:{900000002:'running',900000001:'running'},
    accounts:{900000002:{targetVolume:.8,filledVolume:0,entryStatus:'waiting-quote'},
      900000001:{targetVolume:.4,filledVolume:0,entryStatus:'waiting-quote'}}};
  rememberEntry(f.adapter,entry);
  const [active]=await reconcileEntries(f.adapter,[]);
  assert.equal(active.phase,'running');
  assert.equal(active.accounts[900000002].entryStatus,'waiting-quote');
  assert.equal(active._readError,undefined);
  assert.equal(unfilledEntryCanReset(active),false);
  assert.equal(f.requests.length,1);
  assert.equal(f.calls.length,0);

  f.adapter.exactEntry={...active,phase:'stopped',lanePhases:{900000002:'stopped',900000001:'stopped'}};
  const [stopped]=await reconcileEntries(f.adapter,[]);
  assert.equal(unfilledEntryCanReset(stopped),true);
  assert.equal(f.calls.length,0);
});
function settledUnknownFixture() {
  const f=fixture(39);
  Object.assign(f.entry,{side:'sell',executionPolicy:'hybrid-market-limit-v1',accountExecution:'independent-v4',
    phase:'unknown',lanePhases:{900000001:'unknown',900000002:'unknown'},livePositions:[],lifecycleDeferred:true});
  f.entry.children=['900000002','900000001'].map((account,index)=>({id:f.entry.id+':h'+(index+1),index:index+1,
    state:'confirmed',type:'limit',fillGuardViolated:true,volumes:{[account]:f.entry.accounts[account].filledVolume},
    positions:{[account]:{ticket:account==='900000002'?'71':'81',openingTicket:account==='900000002'?'61':'62',
      volume:f.entry.accounts[account].filledVolume,fillPrice:7644.33}}}));
  for(const [account,h] of Object.entries(f.state.accountStates))for(const [ticket,history] of Object.entries(h.openingStates)) {
    history.exitReasons=[4];
    history.openingProof={kind:'exact-balanced-opening-v1',openingTicket:ticket,positionId:history.positionId,
      symbol:f.entry.symbol,side:f.entry.side,volume:f.entry.accounts[account].filledVolume,fillPrice:7644.33};
  }
  f.adapter.exactEntry=structuredClone(f.entry);
  return f;
}
test('A stopped hybrid market with a zero-price acceptance retires only after an exact broker exit',async()=>{
  for(const mismatch of [null,'volume','ticket','open','missing','active','pending','unrelated']) {
    const f=settledUnknownFixture(), account='900000001';
    Object.assign(f.entry,{phase:'stopped',accountExecution:'independent-v5',lanePhases:{900000001:'stopped',900000002:'stopped'}});
    for(const details of Object.values(f.entry.accounts))details.pendingVolume=0;
    f.entry.accounts[account].targetVolume=.7;
    f.entry.children.push({id:f.entry.id+':h34',index:34,type:'market',state:'unknown',volumes:{[account]:.3},positions:{},
      result:{status:'ok',accountResults:{[account]:{status:'ok',providerOrderId:'82',filledVolume:.3,fillPrice:0}}}});
    const health=f.state.accountStates[account];
    const proof={kind:'exact-balanced-opening-v1',openingTicket:'82',positionId:'82',symbol:'USTEC',side:'sell',volume:.3,fillPrice:28094.7};
    health.openingStates['82']={phase:'closed',ticket:'82',openingProof:proof,exitReasons:[4]};
    if(mismatch==='volume')proof.volume=.2;
    if(mismatch==='ticket')proof.openingTicket='83';
    if(mismatch==='open')health.orders.push({symbol:'USTEC',ticket:'82',__isPosition:true});
    if(mismatch==='missing')delete health.openingStates['82'];
    if(mismatch==='active')f.entry.lanePhases[account]='running';
    if(mismatch==='pending')f.entry.accounts[account].pendingVolume=.3;
    if(mismatch==='unrelated')f.entry.children.push({id:f.entry.id+':h65',index:65,type:'limit',state:'unknown',
      volumes:{900000002:.3},positions:{}});
    const [result]=await reconcileEntries(f.adapter,[f.entry]);
    if(mismatch){assert.notEqual(result.positionLifecycle,'closed',mismatch);continue;}
    assert.equal(result.positionLifecycle,'closed');
    assert.deepEqual(f.calls[0].watch.find(row=>row.ticket==='82'),{account,ticket:'82',symbol:'USTEC'});
    assert.equal(result.children.at(-1).state,'unknown');
    assert.equal(closedSnapshotCanReplace(result,f.entry),true);
    const [again]=await reconcileEntries(f.adapter,[f.entry]);
    assert.equal(again.positionLifecycle,'closed');assert.equal(f.calls.length,1);
  }
});
test('A user-stopped lane projected as unknown closes from its exact zero-price market history',async()=>{
  for(const userStopped of [true,false]) {
    const f=settledUnknownFixture(),account='900000001';
    Object.assign(f.entry,{accountExecution:'independent-v5',lanePhases:{900000001:'unknown',900000002:'stopped'}});
    for(const details of Object.values(f.entry.accounts))details.pendingVolume=0;
    Object.assign(f.entry.accounts[account],{targetVolume:.7,userStopped});
    f.entry.children.push({id:f.entry.id+':h34',index:34,type:'market',state:'unknown',volumes:{[account]:.3},positions:{},
      result:{status:'ok',accountResults:{[account]:{status:'ok',providerOrderId:'82',filledVolume:.3,fillPrice:0}}}});
    f.state.accountStates[account].openingStates['82']={phase:'closed',ticket:'82',openingProof:{
      kind:'exact-balanced-opening-v1',openingTicket:'82',positionId:'82',symbol:'USTEC',side:'sell',volume:.3,fillPrice:28094.7}};
    f.adapter.exactEntry=structuredClone(f.entry);
    const [result]=await reconcileEntries(f.adapter,[f.entry]);
    assert.equal(result.positionLifecycle,userStopped ? 'closed' : undefined);
    assert.equal(f.calls.length,userStopped ? 1 : 0);
    if(userStopped) {
      assert.equal(closedSnapshotCanReplace(result,f.entry),true);
      const [restored]=await reconcileEntries(f.adapter,[f.entry]);
      assert.equal(restored.positionLifecycle,'closed');
      assert.equal(f.calls.length,1);
    }
  }
});
test('A confirmed normal SL close survives stale open snapshots without another broker scan',async()=>{
  const f=fixture();rememberEntry(f.adapter,f.entry);
  const [closed]=await reconcileEntries(f.adapter,[]);assert.equal(closed.positionLifecycle,'closed');
  for(const patch of [{},{hasOpenPositions:null,positionsConfirmed:false,lifecycleDeferred:true},
    {accounts:{900000002:{filledVolume:0,targetVolume:.8},900000001:{filledVolume:0,targetVolume:.4}}}]) {
    const [again]=await reconcileEntries(f.adapter,[{...structuredClone(f.entry),...patch}]);
    assert.equal(again.positionLifecycle,'closed');assert.equal(again.hasOpenPositions,false);
    assert.equal(again._readError,undefined);assert.equal(f.calls.length,1);
  }
  assert.equal(f.entry.hasOpenPositions,true,'Display proof does not rewrite the broker snapshot');
});
test('Cached MT5 exit proof follows the current stop confirmation in both directions',async()=>{
  const f=fixture();
  const pending={...f.entry,phase:'stopped',_stopUnconfirmed:true,livePositions:[]};
  const [closed]=await reconcileEntries(f.adapter,[pending]);
  assert.equal(closed.positionLifecycle,'closed');assert.equal(closed._stopUnconfirmed,true);

  const confirmed={...pending};delete confirmed._stopUnconfirmed;
  rememberEntry(f.adapter,confirmed);
  const [settled]=await reconcileEntries(f.adapter,[confirmed]);
  assert.equal(settled.positionLifecycle,'closed');assert.equal(settled._stopUnconfirmed,undefined);

  const [pendingAgain]=await reconcileEntries(f.adapter,[pending]);
  assert.equal(pendingAgain.positionLifecycle,'closed');assert.equal(pendingAgain._stopUnconfirmed,true);
  assert.equal(f.calls.length,1,'Receipt changes do not require re-reading confirmed broker history');
});
test('Changed ownership, target, pending remainder or active state invalidates a retained close proof',async()=>{
  for(const change of [
    e=>{e.children[0].positions['900000001'].ticket='999';},
    e=>{e.accounts['900000001'].targetVolume=.8;},
    e=>{e.children.push({id:'new-child',state:'pending',positions:{}});},
    e=>{e.phase='running';},e=>{e.protectionPending='protect';},
    e=>{e.accounts['900000001'].pendingVolume=.2;}
  ]) {
    const f=fixture();rememberEntry(f.adapter,f.entry);await reconcileEntries(f.adapter,[]);
    const changed=structuredClone(f.entry);change(changed);rememberEntry(f.adapter,changed);
    assert.notEqual(f.adapter.chunkLifecycleEntries.get(changed.id).positionLifecycle,'closed');
  }
});
test('A broker-proven close supersedes newer display revisions only for the same settled owned journal',async()=>{
  const f=fixture();rememberEntry(f.adapter,f.entry);
  const [closed]=await reconcileEntries(f.adapter,[]);
  const current={...structuredClone(f.entry),viewRevision:900,updatedAt:Date.now()};
  assert.equal(closedSnapshotCanReplace(closed,current),true);
  for(const change of [e=>{e.id='other';},e=>{e.children[0].positions['900000002'].ticket='999';},
    e=>{e.phase='running';},e=>{e.protectionPending='new';},e=>{e.children[0].state='unknown';}]) {
    const changed=structuredClone(current);change(changed);
    assert.equal(closedSnapshotCanReplace(closed,changed),false);
  }
  assert.equal(closedSnapshotCanReplace({...closed,_closedDisplayIdentity:undefined},current),false);
});
test('Present deferred final snapshots still check exits using the same bounded watch',async()=>{
  const f=fixture();
  const [closed]=await reconcileEntries(f.adapter,[{...f.entry,lifecycleDeferred:true,positionsConfirmed:false,
    hasOpenPositions:null,livePositions:[]}]);
  assert.equal(closed.positionLifecycle,'closed');assert.equal(closed.lifecycleDeferred,false);
  assert.equal(f.calls.length,1);
});
test('Removed accounts do not trigger invalid history requests or imply that a position closed',async()=>{
  const f=fixture();
  f.adapter.remoteAccounts=[];
  const entry={...f.entry,livePositions:[],positionsConfirmed:false,hasOpenPositions:null};
  const [waiting]=await reconcileEntries(f.adapter,[entry]);
  assert.equal(f.calls.length,0);
  assert.equal(waiting.positionLifecycle,undefined);
  assert.equal(waiting.positionsConfirmed,false);
  assert.match(waiting._readError,/не подключён/);

  f.adapter.remoteAccounts=['900000001'];
  const [closed]=await reconcileEntries(f.adapter,[entry]);
  assert.equal(f.calls.length,1);
  assert.equal(closed.positionLifecycle,'closed');
});
test('A successful fresh live watch restores optional display flags without changing the parent outcome',async()=>{
  const f=fixture();
  f.state.accountStates['900000001'].orders=[{symbol:'USTEC',ticket:'81'}];
  f.state.accountStates['900000002'].orders=[{symbol:'USTEC',ticket:'71'}];
  const [live]=await reconcileEntries(f.adapter,[{...f.entry,hasOpenPositions:null,positionsConfirmed:false,
    lifecycleDeferred:true,livePositions:[]}]);
  assert.equal(live.hasOpenPositions,true);assert.equal(live.positionsConfirmed,true);
  assert.equal(live.lifecycleDeferred,false);assert.equal(live.phase,'completed');assert.equal(f.calls.length,1);
});
test('The latest observed position gets the first existing poll instead of waiting behind historical entries',async()=>{
  const f=fixture();
  for(let index=0;index<8;index++)rememberEntry(f.adapter,{...structuredClone(f.entry),id:'old-'+index});
  rememberEntry(f.adapter,f.entry);
  const entries=await reconcileEntries(f.adapter,[]);
  assert.equal(entries.find(e=>e.id===f.entry.id).positionLifecycle,'closed');
  assert.equal(entries.filter(e=>e.positionLifecycle==='closed').length,1);assert.equal(f.calls.length,1);
});
test('Priority does not starve older uncertain entries or increase scans per poll',async()=>{
  const f=fixture();for(const health of Object.values(f.state.accountStates))health.openingStates={};
  for(let index=0;index<3;index++)rememberEntry(f.adapter,{...structuredClone(f.entry),id:'wait-'+index});
  for(let index=0;index<6;index++) {
    await reconcileEntries(f.adapter,[]);assert.equal(f.calls.length,index+1);
  }
  assert.equal(f.adapter.chunkLifecycleChecks.get('wait-0'),3);
  assert.equal(f.adapter.chunkLifecycleChecks.get('wait-1'),6);
  assert.equal(f.adapter.chunkLifecycleChecks.get('wait-2'),5);
});
test('A reduced-volume settled independent outcome retires only with exact balanced exit proof',async()=>{
  const f=settledUnknownFixture();
  f.entry.accounts['900000001'].filledVolume=0;f.adapter.exactEntry=structuredClone(f.entry);
  const [closed]=await reconcileEntries(f.adapter,[f.entry]);
  assert.equal(closed.positionLifecycle,'closed');assert.equal(closed.accounts['900000001'].filledVolume,.4);
  const [again]=await reconcileEntries(f.adapter,[f.entry]);assert.equal(again.positionLifecycle,'closed');
  assert.equal(f.calls.length,1);assert.equal(f.requests.length,1);
});
test('A stopped market remainder matches original balanced exits only after proven partial closes',async()=>{
  for(const mismatch of [null,'volume','outgoingDeals','userStopped','ticket','live']) {
    const f=settledUnknownFixture(),account='900000001',child=f.entry.children[1];
    f.entry.accountExecution='independent-v5';f.entry.lanePhases[account]='stopped';
    Object.assign(child,{type:'market',result:{status:'ok'}});
    child.positions[account].volume=.3;
    Object.assign(f.entry.accounts[account],{userStopped:mismatch!=='userStopped',filledVolume:.3,
      entryStatus:'stopped',pendingVolume:0,entryReason:'Parent partially closed by user; no automatic refill'});
    const proof=f.state.accountStates[account].openingStates['62'].openingProof;
    Object.assign(proof,{incomingDeals:1,outgoingDeals:mismatch==='outgoingDeals'?1:2});
    if(mismatch==='volume')proof.volume=.5;
    if(mismatch==='ticket')proof.positionId='99';
    if(mismatch==='live')f.state.accountStates['900000002'].orders=[{ticket:'71',symbol:f.entry.symbol}];
    f.adapter.exactEntry=structuredClone(f.entry);
    const [result]=await reconcileEntries(f.adapter,[f.entry]);
    if(!mismatch)assert.equal(result.positionLifecycle,'closed');
    else if(mismatch==='live')assert.equal(result.positionLifecycle,'partial-closed');
    else assert.match(result._readError,/сбалансированная/);
  }
});
function closedReducedFixture() {
  const f=settledUnknownFixture();
  f.entry.phase='completed';f.entry.lanePhases={900000001:'completed',900000002:'completed'};
  f.entry.lifecycleDeferred=false;
  f.entry.accounts['900000001'].filledVolume=0;
  f.adapter.exactEntry=structuredClone(f.entry);
  return f;
}
test('Manual full exits retire a stopped v5 parent with an unknown close receipt without replaying or claiming command success',async()=>{
  const f=settledUnknownFixture();
  Object.assign(f.entry,{accountExecution:'independent-v5',closurePending:'failed-close',lanePhases:{900000001:'stopped',900000002:'stopped'}});
  f.adapter.exactEntry=structuredClone(f.entry);
  const receipt={id:'failed-close',status:'unknown'};f.adapter.commandJournal={records:[{result:receipt}]};
  const [closed]=await reconcileEntries(f.adapter,[f.entry]);
  assert.equal(closed.positionLifecycle,'closed');assert.equal(closed.controlOutcomeUnresolved,true);
  assert.equal(closed.closurePending,'failed-close');assert.equal(receipt.status,'unknown');
  assert.equal(f.requests.length,1);assert.equal(f.calls.length,1);
  const [again]=await reconcileEntries(f.adapter,[structuredClone(f.entry)]);
  assert.equal(again.positionLifecycle,'closed');assert.equal(f.requests.length,1);assert.equal(f.calls.length,1);
  for(const phase of ['unknown','completed']) {
    const restarted=structuredClone(f.entry);restarted.lanePhases={900000001:phase,900000002:phase};
    const [restored]=await reconcileEntries(f.adapter,[restarted]);
    assert.equal(restored.positionLifecycle,'closed','Restarted non-active account labels cannot revive an exactly closed position');
    assert.equal(f.calls.length,1);
  }
  assert.equal(f.entry.phase,'unknown','Never alter the VPS parent record');
  f.entry.children[0].positions['900000002'].ticket='999';
  f.adapter.exactEntry=structuredClone(f.entry);
  const [changed]=await reconcileEntries(f.adapter,[f.entry]);
  assert.notEqual(changed.positionLifecycle,'closed','Changed ownership invalidates a cached display proof');
});
test('Uncertain close display never retires partial targets, active lanes, unresolved orders or incomplete exits',async()=>{
  for(const change of [
    f=>{f.entry.accounts['900000001'].filledVolume=.2;},
    f=>{f.entry.lanePhases['900000001']='running';},
    f=>{f.entry.children[0].state='unknown';},
    f=>{f.entry.protectionPending='pending';},
    f=>{f.entry.accounts['900000001'].commonStopUncertain=true;},
    f=>{f.state.accountStates['900000001'].openingStates['62'].phase='opened';},
    f=>{delete f.state.accountStates['900000001'].openingStates['62'].openingProof;}
  ]) {
    const f=settledUnknownFixture();
    Object.assign(f.entry,{accountExecution:'independent-v5',closurePending:'failed-close',lanePhases:{900000001:'stopped',900000002:'stopped'}});
    change(f);f.adapter.exactEntry=structuredClone(f.entry);
    const [entry]=await reconcileEntries(f.adapter,[f.entry]);assert.notEqual(entry.positionLifecycle,'closed');
  }
});
test('Protection-refreshed remaining volume retires only after fresh exact full exits, preserving acquired display volume',async()=>{
  for(const present of [true,false])for(const bothReduced of [false,true]) {
    const f=closedReducedFixture();
    if(bothReduced)f.entry.accounts['900000002'].filledVolume=f.adapter.exactEntry.accounts['900000002'].filledVolume=0;
    rememberEntry(f.adapter,f.entry);
    const [closed]=await reconcileEntries(f.adapter,present?[f.entry]:[]);
    assert.equal(closed.positionLifecycle,'closed');assert.equal(closed._readError,undefined);
    assert.equal(closed.accounts['900000001'].filledVolume,.4);
    assert.equal(closed.accounts['900000002'].filledVolume,.8);
    assert.equal(closed.accounts['900000001'].freeVolume,0);
    assert.equal(f.entry.accounts['900000001'].filledVolume,0,'Never change the server record');
    assert.equal(f.calls.length,1);assert.equal(f.calls[0].maxAgeMs,0);
    await reconcileEntries(f.adapter,[]);assert.equal(f.calls.length,1);
  }
});
function partlyClosedReducedFixture() {
  const f=closedReducedFixture();
  const account='900000002',closed='900000001',first=f.entry.children[1];
  f.entry.accountExecution='independent-v5';
  first.volumes[closed]=first.positions[closed].volume=.2;
  f.state.accountStates[closed].openingStates['62'].openingProof.volume=.2;
  f.entry.children.push({id:f.entry.id+':h34',index:34,state:'confirmed',type:'market',volumes:{[closed]:.2},
    positions:{[closed]:{ticket:'82',openingTicket:'63',volume:.2,fillPrice:7644.33}}});
  f.state.accountStates[closed].openingStates['63']={phase:'closed',exitReasons:[4],openingProof:{
    kind:'exact-balanced-opening-v1',openingTicket:'63',positionId:'82',symbol:'USTEC',side:'sell',volume:.2,fillPrice:7644.33}};
  f.state.accountStates[account].openingStates['61']={phase:'opened',ticket:'71'};
  f.state.accountStates[account].orders=[{ticket:'71',account,symbol:'USTEC',type:'sell',lots:.8,
    open_price:7644.33,__isPosition:true,entryPlan:{id:f.entry.id}}];
  f.entry.livePositions=[{account,ticket:'71',volume:.8}];
  f.adapter.exactEntry=structuredClone(f.entry);
  return f;
}
test('Exact exits on a reduced account coexist with confirmed live positions on another account',async()=>{
  for(const present of [true,false]) {
    const f=partlyClosedReducedFixture();rememberEntry(f.adapter,f.entry);
    const [mixed]=await reconcileEntries(f.adapter,present?[f.entry]:[]);
    assert.equal(mixed.phase,'completed');assert.equal(mixed.positionLifecycle,'partial-closed');
    assert.equal(mixed._readError,undefined);assert.equal(mixed.hasOpenPositions,true);assert.equal(mixed.positionsConfirmed,true);
    assert.equal(mixed.accounts['900000001'].filledVolume,0);assert.equal(mixed.accounts['900000002'].filledVolume,.8);
    assert.deepEqual(mixed.closeDetails['900000001'].map(row=>row.ticket),['62','63']);
    assert.deepEqual(mixed.livePositions,[{account:'900000002',ticket:'71',volume:.8}]);
    assert.equal(unfilledEntryCanReset(mixed),false);assert.equal(closedSnapshotCanReplace(mixed,f.entry),false);
    assert.equal(f.calls.length,1);assert.equal(f.requests.length,present?0:1);
  }
});
test('Reduced-volume partial exit remains uncertain with a wrong live tuple, wrong remainder or incomplete exit',async()=>{
  for(const change of [
    (f,row)=>{row.account='900000001';},(f,row)=>{row.symbol='SPX500';},(f,row)=>{row.type='buy';},
    (f,row)=>{row.ticket='999';},(f,row)=>{row.open_price=7644.32;},(f,row)=>{row.lots=.7;},
    (f,row)=>{row.entryPlan.id='other';},(f,row)=>{row.__isPosition=false;},
    f=>{f.entry.accounts['900000002'].filledVolume=.7;},f=>{f.entry.accounts['900000001'].filledVolume=.2;},
    f=>{f.entry.accounts['900000002'].protectionPending='unresolved';},
    f=>{f.state.accountStates['900000002'].openingStates['61'].phase='unknown';},
    f=>{delete f.state.accountStates['900000001'].openingStates['63'].openingProof;}
  ]) {
    const f=partlyClosedReducedFixture();change(f,f.state.accountStates['900000002'].orders[0]);
    const [entry]=await reconcileEntries(f.adapter,[f.entry]);
    assert.equal(entry.positionLifecycle,undefined);assert.ok(entry._readError);
    assert.equal(unfilledEntryCanReset(entry),false);
  }
});
test('Reduced-volume recovery never hides missing fills, live positions, pending commands or incomplete broker proofs',async()=>{
  for(const change of [
    f=>{f.entry.children[1].positions['900000001'].volume=.1;},
    f=>{f.entry.children.pop();},
    f=>{f.entry.accounts['900000002'].filledVolume=.9;},
    f=>{f.entry.children[1].id='wrong';},
    f=>{f.entry.children[1].state='unknown';},
    f=>{f.entry.lanePhases['900000001']='running';},
    f=>{f.entry.protectionPending='in-flight';},
    f=>{f.entry.closurePending='in-flight';},
    f=>{f.entry.reconciliation={status:'checking'};},
    f=>{f.state.accountStates['900000001'].connected=false;},
    f=>{f.state.accountStates['900000001'].server='wrong';},
    f=>{delete f.state.accountStates['900000001'].openingStates['62'].openingProof;},
    f=>{f.state.accountStates['900000001'].openingStates['62'].phase='cancelled';},
    f=>{f.state.accountStates['900000001'].orders=[{symbol:'USTEC',ticket:'81'}];},
    f=>{f.state.accountStates['900000001'].openingStates['62'].openingProof.volume=.2;}
  ]) {
    const f=closedReducedFixture();change(f);f.adapter.exactEntry=structuredClone(f.entry);
    rememberEntry(f.adapter,f.entry);
    const [entry]=await reconcileEntries(f.adapter,[]);
    assert.notEqual(entry.positionLifecycle,'closed');assert.ok(entry._readError);
  }
});
test('Settled v4 fills stopped by price/risk guard retire after both exact SL exits, including a deferred present card',async()=>{
  for(const present of [true,false]) {
    const f=settledUnknownFixture();rememberEntry(f.adapter,f.entry);
    const [closed]=await reconcileEntries(f.adapter,present?[f.entry]:[]);
    assert.equal(closed.positionLifecycle,'closed');assert.equal(closed.phase,'stopped');
    assert.equal(closed.hasOpenPositions,false);assert.equal(closed.positionsConfirmed,true);
    assert.equal(f.requests.length,1);assert.equal(f.calls.length,1);
    assert.ok(f.requests.every(route=>route.startsWith('/entry-plan?id=')));
    assert.deepEqual(closed.closeDetails['900000002'][0].exitReasons,[4]);
  }
});
test('Unknown v4 lifecycle never retires active lanes, unresolved orders, protective commands or incomplete exit proofs',async()=>{
  for(const change of [
    f=>{f.adapter.exactEntry.lanePhases['900000001']='running';},
    f=>{delete f.adapter.exactEntry.lanePhases['900000001'];},
    f=>{f.adapter.exactEntry.children[0].state='unknown';},
    f=>{f.adapter.exactEntry.children[0].state='pending';},
    f=>{f.adapter.exactEntry.protectionPending='in-flight';},
    f=>{f.adapter.exactEntry.closurePending='in-flight';},
    f=>{f.adapter.exactEntry.reconciliation={status:'checking'};},
    f=>{delete f.state.accountStates['900000001'].openingStates['62'].openingProof;},
    f=>{f.state.accountStates['900000001'].openingStates['62'].openingProof.volume=.1;},
    f=>{f.state.accountStates['900000001'].openingStates['62'].openingProof.fillPrice=7644.73;},
    f=>{f.state.accountStates['900000001'].openingStates['62'].openingProof.positionId='999';},
    f=>{f.state.accountStates['900000001'].openingStates['62'].openingProof.side='buy';},
    f=>{f.state.accountStates['900000001'].openingStates['62'].phase='cancelled';},
    f=>{f.state.accountStates['900000001'].orders=[{symbol:f.entry.symbol,ticket:'81',__isPosition:true}];},
    f=>{f.state.accountStates['900000001'].connected=false;}
  ]) {
    const f=settledUnknownFixture();change(f);
    const [entry]=await reconcileEntries(f.adapter,[f.entry]);
    assert.notEqual(entry.positionLifecycle,'closed');assert.equal(unfilledEntryCanReset(entry),false);
  }
});
test('Full broker exit unlocks for TP, SL, manual and unknown reasons without inventing a profit label',async()=>{
  for(const reason of [0,4,5,6,999]) {
    const f=fixture();rememberEntry(f.adapter,f.entry);
    for(const h of Object.values(f.state.accountStates))for(const state of Object.values(h.openingStates))state.exitReasons=[reason];
    const [closed]=await reconcileEntries(f.adapter,[]);assert.equal(closed.positionLifecycle,'closed');
    assert.deepEqual(closed.closeDetails[900000002][0].exitReasons,[reason]);
  }
});
test('Absence, incomplete history, disconnection and wrong account/server never unlock or label TP',async()=>{
  for(const change of [h=>delete h.openingStates['61'],h=>h.openingStates['61']={phase:'unknown'},h=>h.connected=false,h=>h.account='other',h=>h.server='other']) {
    const f=fixture();rememberEntry(f.adapter,f.entry);change(f.state.accountStates[900000002]);
    const [entry]=await reconcileEntries(f.adapter,[]);
    assert.notEqual(entry.positionLifecycle,'closed');assert.ok(entry._readError);assert.equal(unfilledEntryCanReset(entry),false);
  }
});
test('A changed position ticket linked by the broker remains open even after the old plan disappears',async()=>{
  const f=fixture();rememberEntry(f.adapter,f.entry);
  const h=f.state.accountStates[900000002];h.openingStates['61']={phase:'opened',ticket:'91'};h.orders=[{symbol:'USTEC',ticket:'91',identifier:'71',__isPosition:true}];
  const [entry]=await reconcileEntries(f.adapter,[]);assert.equal(entry.positionLifecycle,'partial-closed');
  assert.equal(unfilledEntryCanReset(entry),false);assert.equal(entry.closeDetails[900000002],undefined);
});
test('An active partial entry can vanish only after confirmed full exit and a fresh v34 list excludes its plan',async()=>{
  const f=fixture();f.entry.phase='paused';rememberEntry(f.adapter,f.entry);
  f.state.entryPlans=[{id:f.entry.id,phase:'paused'}];
  assert.notEqual((await reconcileEntries(f.adapter,[]))[0].positionLifecycle,'closed');
  f.state.entryPlans=[];f.state.version=999;
  assert.notEqual((await reconcileEntries(f.adapter,[]))[0].positionLifecycle,'closed');
  f.state.version=34;
  assert.equal((await reconcileEntries(f.adapter,[]))[0].positionLifecycle,'closed');
});
test('A pending remainder or unknown submission stays locked despite closed known positions',async()=>{
  for(const state of ['pending','sending','unknown','cancelling','cancel-unknown']) {
    const f=fixture();f.entry.children.push({type:'limit',state});rememberEntry(f.adapter,f.entry);
    const [entry]=await reconcileEntries(f.adapter,[]);assert.notEqual(entry.positionLifecycle,'closed');assert.equal(unfilledEntryCanReset(entry),false);
  }
});
test('Unfilled reset requires terminal acknowledgement, zero fills on every account and no uncertainty',()=>{
  const empty={phase:'stopped',accounts:{900000002:{filledVolume:0},900000001:{filledVolume:0}},children:[]};
  assert.equal(unfilledEntryCanReset(empty),true);
  for(const update of [{phase:'armed'},{accounts:{}},{accounts:{900000002:{filledVolume:0},900000001:{filledVolume:.1}}},{_readError:'timeout'},{hasOpenPositions:true},{children:[{state:'unknown'}]}])assert.equal(unfilledEntryCanReset({...empty,...update}),false);
});
test('Captured ticket evidence is required for every filled account and bounded to 400 watches',()=>{
  const f=fixture();delete f.entry.children[0].positions[900000001];assert.throws(()=>entryWatch(f.entry),/точных номеров/);
  f.entry.children=Array.from({length:401},(_,i)=>({positions:{900000002:{ticket:String(100+i)},900000001:{ticket:'81'}}}));
  assert.throws(()=>entryWatch(f.entry),/номера входа/);
});
test('A position closed by a fast SL or TP before the first UI poll still resets from exact durable broker evidence',async()=>{
  const f=fixture();f.entry.phase='armed';f.entry.children=[];f.entry.livePositions=[];
  for(const account of Object.values(f.entry.accounts))account.filledVolume=0;
  for(const [account,health] of Object.entries(f.state.accountStates))health.timeRules=[{
    id:f.entry.id+':c1'+(account==='900000002'?'':':'+account),openingId:f.entry.id+':c1'+(account==='900000002'?'':':'+account),
    symbol:'USTEC',ticket:account==='900000002'?'61':'62',state:'completed',result:{status:'ok',phase:'closed'}}];
  rememberEntry(f.adapter,f.entry);const [closed]=await reconcileEntries(f.adapter,[]);
  assert.equal(closed.positionLifecycle,'closed');assert.equal(f.calls.length,2);assert.equal(f.calls[1].watch.length,2);
});
test('A fast missing entry stays locked when durable identities belong to another entry or one account is still uncertain',async()=>{
  for(const wrong of ['parent','symbol','unknown']) {
    const f=fixture();f.entry.phase='armed';f.entry.children=[];
    for(const account of Object.values(f.entry.accounts))account.filledVolume=0;
    for(const [account,h] of Object.entries(f.state.accountStates)) {
      const id=(wrong==='parent'?'unrelated':f.entry.id)+':c1'+(account==='900000002'?'':':'+account);
      h.timeRules=[{id,openingId:id,symbol:wrong==='symbol'?'SPX500':'USTEC',ticket:account==='900000002'?'61':'62',state:wrong==='unknown'?'unknown':'completed',result:{status:'ok',phase:'closed'}}];
    }
    rememberEntry(f.adapter,f.entry);const [entry]=await reconcileEntries(f.adapter,[]);
    assert.notEqual(entry.positionLifecycle,'closed');assert.ok(entry._readError);assert.equal(f.calls.length,1);
  }
});

test('v35 hybrid and legacy positions complete only after exact full broker exit on both accounts',async()=>{
  for(const executionPolicy of ['hybrid-market-limit-v1','market-limit',undefined]) {
    const f=fixture(35);f.entry.executionPolicy=executionPolicy;f.entry.phase='paused';
    rememberEntry(f.adapter,f.entry);
    const [entry]=await reconcileEntries(f.adapter,[]);
    assert.equal(entry.positionLifecycle,'closed');assert.equal(entry.phase,'stopped');assert.equal(f.calls.length,1);
    assert.equal(entry.hasOpenPositions,false);
  }
  for(const version of [34,40]) {
    const f=fixture(version);f.entry.executionPolicy='hybrid-market-limit-v1';rememberEntry(f.adapter,f.entry);
    const [entry]=await reconcileEntries(f.adapter,[]);
    assert.notEqual(entry.positionLifecycle,'closed');assert.ok(entry._readError);
  }
});

function fastFixture({version=35,policy='hybrid-market-limit-v1',kind='h',index='1'}={}) {
  const f=fixture(version);
  const filled=JSON.parse(JSON.stringify(f.entry));
  f.entry.executionPolicy=policy;f.entry.phase='armed';f.entry.children=[];f.entry.livePositions=[];
  for(const account of Object.values(f.entry.accounts))account.filledVolume=0;
  for(const [account,health] of Object.entries(f.state.accountStates)) {
    const id=f.entry.id+':'+kind+index+(account==='900000002' ? '' : ':'+account);
    health.timeRules=[{id,openingId:id,symbol:'USTEC',ticket:account==='900000002'?'61':'62',
      state:'completed',result:{status:'ok',phase:'closed'}}];
  }
  if(policy==='hybrid-market-limit-v1')f.adapter.exactEntry={...filled,executionPolicy:policy,phase:'stopped',
    children:Array.from({length:Number(index)},(_,offset)=>({id:filled.id+':h'+(offset+1),index:offset+1,
      state:offset+1===Number(index) ? 'confirmed' : 'rejected',positions:offset+1===Number(index) ? filled.children[0].positions : {}}))};
  return f;
}

test('v35 fast hybrid SL/TP uses its exact durable parent through h512; legacy c remains recoverable',async()=>{
  for(const options of [{index:'1'},{index:'512'},{policy:'market-limit',kind:'c'}]) {
    const f=fastFixture(options);rememberEntry(f.adapter,f.entry);
    const [entry]=await reconcileEntries(f.adapter,[]);
    assert.equal(entry.positionLifecycle,'closed');assert.equal(entry.phase,'stopped');
    assert.equal(f.calls.length,options.policy==='market-limit' ? 2 : 1);
    assert.equal(f.calls.at(-1).watch.length,2);
    assert.equal(f.requests.length,options.policy==='market-limit' ? 0 : 1);
    if(f.requests.length)assert.equal(f.requests[0],'/entry-plan?id=entry-1');
  }
});

test('v36 protection receiver preserves exact hybrid and legacy retirement, including fast exits, while uncertain account evidence keeps the card locked',async()=>{
  for(const policy of ['hybrid-market-limit-v1','market-limit',undefined]) {
    const f=fixture(36);f.entry.executionPolicy=policy;rememberEntry(f.adapter,f.entry);
    assert.equal((await reconcileEntries(f.adapter,[]))[0].positionLifecycle,'closed');
  }
  for(const options of [{version:36,index:'512'},{version:36,policy:'market-limit',kind:'c'}]) {
    const f=fastFixture(options);rememberEntry(f.adapter,f.entry);
    assert.equal((await reconcileEntries(f.adapter,[]))[0].positionLifecycle,'closed');
  }
  for(const change of [f=>f.state.accountStates['900000001'].connected=false,
    f=>f.state.accountStates['900000001'].openingStates['62'].phase='unknown',
    f=>f.adapter.exactEntry=null]) {
    const f=fastFixture({version:36});change(f);rememberEntry(f.adapter,f.entry);
    const [entry]=await reconcileEntries(f.adapter,[]);
    assert.notEqual(entry.positionLifecycle,'closed');assert.ok(entry._readError);
  }
});

test('v37 speed receiver retires filled terminal and fast-exit parents only after exact exits on every account',async()=>{
  for(const phase of ['completed','stopped'])for(const policy of ['hybrid-market-limit-v1','market-limit',undefined]) {
    const f=fixture(37);f.entry.phase=phase;f.entry.executionPolicy=policy;rememberEntry(f.adapter,f.entry);
    const [entry]=await reconcileEntries(f.adapter,[]);
    assert.equal(entry.positionLifecycle,'closed');assert.equal(entry.hasOpenPositions,false);
    assert.equal(f.calls.length,1);assert.equal(f.calls[0].maxAgeMs,0);assert.equal(f.calls[0].watch.length,2);
  }
  for(const options of [{version:37,index:'512'},{version:37,policy:'market-limit',kind:'c'}]) {
    const f=fastFixture(options);rememberEntry(f.adapter,f.entry);
    assert.equal((await reconcileEntries(f.adapter,[]))[0].positionLifecycle,'closed');
  }
  for(const change of [f=>f.state.accountStates['900000001'].connected=false,
    f=>f.state.version=40,
    f=>f.state.accountStates['900000001'].openingStates['62'].phase='unknown',
    f=>f.adapter.exactEntry.children[0].state='unknown',f=>f.adapter.exactEntry=null]) {
    const f=fastFixture({version:37});change(f);rememberEntry(f.adapter,f.entry);
    const [entry]=await reconcileEntries(f.adapter,[]);
    assert.notEqual(entry.positionLifecycle,'closed');assert.ok(entry._readError || entry.children.some(child=>child.state==='unknown'));
    assert.equal(unfilledEntryCanReset(entry),false);
  }
});

test('v38 and v39 receivers preserve broker-proven lifecycle retirement and future versions remain closed',async()=>{
  for(const version of [38,39,40]) {
    const f=fastFixture({version});rememberEntry(f.adapter,f.entry);
    const [entry]=await reconcileEntries(f.adapter,[]);
    assert.equal(entry.positionLifecycle==='closed',version<40);
    if(version===40)assert.equal(unfilledEntryCanReset(entry),false);
  }
});

test('v35 exact hybrid recovery rejects foreign identity, truncated children and uncertain outcomes without falling back to global rules',async()=>{
  for(const change of [
    latest=>{latest.id='entry-other';},
    latest=>{latest.symbol='SPX500';},
    latest=>{latest.executionPolicy='market-limit';},
    latest=>{latest.side='sell';},
    latest=>{delete latest.accounts['900000001'];},
    latest=>{latest.children[0].id='entry-1:c1';},
    latest=>{latest.children[0].id='entry-1:h0';},
    latest=>{latest.children[0].id='entry-1:h01';},
    latest=>{latest.children[0].id='entry-1:h513';},
    latest=>{latest.children[0].id+=':900000001';},
    latest=>{latest.children[0].index=2;},
    latest=>{latest.children=[];},
    latest=>{latest.children[0].positions['999']={ticket:'999'};},
    latest=>{latest.phase='unknown';},
    latest=>{latest.children[0].state='unknown';}
  ]) {
    const f=fastFixture();change(f.adapter.exactEntry);rememberEntry(f.adapter,f.entry);
    const [entry]=await reconcileEntries(f.adapter,[]);
    assert.notEqual(entry.positionLifecycle,'closed');assert.equal(unfilledEntryCanReset(entry),false);
  }
  const missing=fastFixture();missing.adapter.exactEntry=null;rememberEntry(missing.adapter,missing.entry);
  const [locked]=await reconcileEntries(missing.adapter,[]);
  assert.notEqual(locked.positionLifecycle,'closed');assert.ok(locked._readError);assert.equal(missing.calls.length,0);
});

function largeHybridFixture() {
  const f=fixture(35);
  f.entry.executionPolicy='hybrid-market-limit-v1';f.entry.phase='completed';f.entry.livePositions=[];
  for(const account of Object.keys(f.entry.accounts)) {
    f.entry.accounts[account]={filledVolume:2,targetVolume:2};
    f.state.accountStates[account].openingStates={};
  }
  // 100 market parts plus 100 filled support limits: 200 positions/account.
  f.entry.children=Array.from({length:200},(_,index)=>{
    const positions={};
    for(const [offset,account] of ['900000001','900000002'].entries()) {
      const ticket=String(100000+index*2+offset);
      positions[account]={ticket,openingTicket:ticket,volume:.01};
      f.state.accountStates[account].openingStates[ticket]={phase:'closed',exitReasons:[5]};
    }
    return {id:f.entry.id+':h'+(index+1),index:index+1,type:index%2 ? 'market' : 'limit',state:'confirmed',positions};
  });
  return f;
}

test('100 market parts and filled support limits across two accounts close using four fresh batches of at most 100 watches',async()=>{
  const f=largeHybridFixture();rememberEntry(f.adapter,f.entry);
  const [closed]=await reconcileEntries(f.adapter,[]);
  assert.equal(closed.positionLifecycle,'closed');assert.equal(f.calls.length,4);assert.equal(f.requests.length,1);
  assert.ok(f.calls.every(call=>call.maxAgeMs===0 && call.watch.length===100));
  assert.equal(new Set(f.calls.flatMap(call=>call.watch.map(row=>row.account+':'+row.ticket))).size,400);
  assert.equal(closed.closeDetails['900000001'].length,200);assert.equal(closed.closeDetails['900000002'].length,200);
});

test('200 filled children plus one or 312 durable cancelled zero-fill supports still need exactly 400 watches',async()=>{
  for(const childCount of [201,512]) {
    const f=largeHybridFixture();
    for(let index=200;index<childCount;index++)f.entry.children.push({id:f.entry.id+':h'+(index+1),index:index+1,type:'limit',
      state:'cancelled',positions:{},result:{status:'ok',primaryAccount:'900000002',
        accountResults:{900000002:{status:'ok',providerOrderId:String(500000+index)},900000001:{status:'ok',providerOrderId:String(600000+index)}}}});
    rememberEntry(f.adapter,f.entry);
    const [entry]=await reconcileEntries(f.adapter,[]);
    assert.equal(entry.positionLifecycle,'closed');assert.equal(entry.children.length,childCount);
    assert.equal(f.calls.length,4);assert.equal(f.calls.flatMap(call=>call.watch).length,400);
    assert.ok(f.calls.every(call=>call.watch.length===100));
    assert.ok(f.calls.flatMap(call=>call.watch).every(row=>Number(row.ticket)<500000));
  }
});

test('an unresolved zero-fill support keeps all 200 closed filled children locked',async()=>{
  for(const state of ['pending','cancelling','cancel-unknown','unknown']) {
    const f=largeHybridFixture();
    f.entry.children.push({id:f.entry.id+':h201',index:201,type:'limit',state,positions:{},
      result:{status:'ok',primaryAccount:'900000002',accountResults:{900000002:{status:'ok',providerOrderId:'500200'},900000001:{status:'ok',providerOrderId:'600200'}}}});
    rememberEntry(f.adapter,f.entry);
    const [entry]=await reconcileEntries(f.adapter,[]);
    assert.notEqual(entry.positionLifecycle,'closed');assert.equal(unfilledEntryCanReset(entry),false);
    assert.equal(f.calls.flatMap(call=>call.watch).length,400);
  }
});

test('an unknown later history batch freezes the whole hybrid completion and evidence is not reused on the next poll',async()=>{
  const f=largeHybridFixture();let round=0;
  f.adapter.managementState=async options=>{
    f.calls.push(options);round++;
    const state=JSON.parse(JSON.stringify(f.state));
    if(round===3) {
      const item=options.watch[0];state.accountStates[item.account].openingStates[item.ticket]={phase:'unknown'};
    }
    return state;
  };
  rememberEntry(f.adapter,f.entry);
  let [entry]=await reconcileEntries(f.adapter,[]);
  assert.notEqual(entry.positionLifecycle,'closed');assert.ok(entry._readError);assert.equal(f.calls.length,3);
  assert.equal(entry.closeDetails,undefined,'A failed pass publishes no partial batch evidence');
  f.calls.length=0;
  [entry]=await reconcileEntries(f.adapter,[]);
  assert.equal(entry.positionLifecycle,'closed');assert.equal(f.calls.length,4,'All four batches must be requested again');
});

test('the durable latest parent resolves a stale pending support only when cancellation and all position exits are confirmed',async()=>{
  const f=fixture(35);f.entry.executionPolicy='hybrid-market-limit-v1';f.entry.phase='running';
  const support={id:'entry-1:h1',index:1,type:'limit',state:'pending',positions:{},
    result:{status:'ok',primaryAccount:'900000002',accountResults:{900000002:{status:'ok',providerOrderId:'51'},900000001:{status:'ok',providerOrderId:'52'}}}};
  const market={...f.entry.children[0],id:'entry-1:h2',index:2,type:'market'};
  f.entry.children=[support,market];
  f.adapter.exactEntry={...f.entry,phase:'stopped',children:[{...support,state:'cancelled'},market]};
  f.state.accountStates['900000002'].openingStates['51']={phase:'cancelled'};
  f.state.accountStates['900000001'].openingStates['52']={phase:'cancelled'};
  rememberEntry(f.adapter,f.entry);
  const [entry]=await reconcileEntries(f.adapter,[]);
  assert.equal(entry.positionLifecycle,'closed');assert.equal(entry.children[0].state,'cancelled');
  assert.equal(f.requests.length,1);assert.equal(f.calls[0].watch.length,2);
});

test('v35 pending remainder and incomplete or disconnected broker history keep the hybrid card locked',async()=>{
  for(const change of [
    f=>{f.entry.children.push({type:'limit',state:'pending'});},
    f=>{f.entry.children.push({type:'market',state:'unknown'});},
    f=>{delete f.state.accountStates['900000001'].openingStates['62'];},
    f=>{f.state.accountStates['900000001'].connected=false;}
  ]) {
    const f=fixture(35);f.entry.executionPolicy='hybrid-market-limit-v1';change(f);rememberEntry(f.adapter,f.entry);
    const [entry]=await reconcileEntries(f.adapter,[]);
    assert.notEqual(entry.positionLifecycle,'closed');assert.equal(unfilledEntryCanReset(entry),false);
  }
});
