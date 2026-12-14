const test=require('node:test');
const assert=require('node:assert/strict');
const {CandleLevelSync,updateManagedLevels,OWNER}=require('../module/candleLevels');
const {snapshotCandlePage}=require('../module/page');
const NAS='CAPITALCOM:NAS100',SPX='SPREADEX:SPX',scope='working';
const config={mappings:[{enabled:true,sourceSymbol:NAS,mt5Symbol:'USTEC',sourceLayout:scope},
  {enabled:true,sourceSymbol:SPX,mt5Symbol:'SPX500',sourceLayout:scope}]};
const source=(symbol,price=30000)=>({symbol,serverUpdateTime:10,state:{type:'LineToolHorzRay',
  points:[{time_t:1791981720,interval:'1',price}],state:{symbol}}});
function fixture(){
  let now=1800000000000;
  const old=new CandleLevelSync({getConfig:()=>config,clock:()=>now});
  for(const [id,symbol,price] of [['keep',NAS,30000],['old-near',NAS,30003],['hidden',SPX,7700]]) {
    old.acceptSource(id,source(symbol,price),{scope});
    Object.assign(old.records.get(id),{side:'high',endTime:1791981780,price,brokerSymbol:old.records.get(id).symbol,phase:'ready'});
  }
  const calls=[],published=[];
  const sync=new CandleLevelSync({initial:old.serialize(),getConfig:()=>config,clock:()=>now,
    publish:async levels=>published.push(levels),getAdapter:()=>({capabilities:['candle-levels','candle-levels-window'],
      candleSymbol:s=>s,request:async(route,payload)=>{
        calls.push(payload);return {candleLevels:{snapshotApplied:true,levels:[]}};
      }})});
  const inventory=(ids,{pending=['hidden'],complete=false,selectedScope=scope}={})=>{
    sync.acceptOpenCharts([scope],now);
    sync.acceptSnapshot({sources:ids.includes('keep')?[['keep',source(NAS)]]:[],series:[],readStartedAt:now,
      inventory:{scope:selectedScope,complete:true,symbols:[{symbol:NAS,ids,complete,pendingSaveIds:pending}]}});
  };
  return {sync,calls,published,inventory,advance(){now+=10000;}};
}
test('restart cannot recreate cached MT5 drawings or republish stale LT prices before source reconciliation',async()=>{
  const f=fixture();await f.sync.tick();
  assert.equal(f.calls.length,0);assert.deepEqual(f.published.at(-1),{});
  const existing={groups:[{key:'nas',source:OWNER,ticker:'USTEC',levels:[29999]},
    {key:'spx',source:OWNER,ticker:'SPX500',levels:[7699]}]};
  assert.deepEqual(updateManagedLevels(existing,{}, {preserveUnspecified:true}),existing);
});
test('a pending sibling cannot hold a verified LT price or resurrect an unseen price',async()=>{
  const {sync,inventory}=fixture();
  const group={key:'nas',source:OWNER,ticker:'USTEC',levels:[29999,30000]};
  let live={groups:[group,{key:'manual',ticker:'USTEC',levels:[30100]}]};
  sync.publish=async (_,latest)=>{
    live=updateManagedLevels(live,latest(live),{preserveUnspecified:true});
    return {USTEC:live.groups[0].levels};
  };
  inventory(['keep']);
  sync.acceptSource('new',source(NAS,30008),{scope});
  const row=sync.records.get('new');
  Object.assign(row,{phase:'ready',price:30009,side:'low',endTime:1791981780});
  await sync.publishCurrent();
  assert.deepEqual(live.groups[0].levels,[29999,30000,30009]);
  assert.ok(sync.awaitingSources.has('old-near'));
  sync.acceptSource('new',null,{scope,local:true});
  await sync.publishCurrent();
  assert.deepEqual(live.groups[0].levels,[29999,30000]);
  assert.deepEqual(live.groups[1].levels,[30100]);
  assert.deepEqual(group.levels,[29999,30000]);
});
test('a stranded deletion of hidden SPX does not block two complete Nasdaq absence proofs',async()=>{
  const f=fixture();f.inventory(['keep']);
  assert.equal(f.sync.records.get('old-near').removed,false);
  assert.deepEqual(f.sync.publicationLevels(),{});
  f.advance();f.inventory(['keep']);
  assert.equal(f.sync.records.get('old-near').removed,true);
  assert.equal(f.sync.records.get('hidden').removed,false);
  assert.deepEqual(f.sync.publicationLevels(),{USTEC:[30000]});
  await f.sync.tick();
  assert.ok(f.calls.some(row=>row?.action==='delete'&&row.id===f.sync.records.get('old-near').id));
  assert.ok(!f.calls.some(row=>row?.id===f.sync.records.get('hidden').id));
});
test('unknown, same-symbol, unproven-origin and mixed pending deletions still block absence',()=>{
  for(const pending of [['unknown'],['keep'],['hidden','unknown']]) {
    const f=fixture();f.inventory(['keep'],{pending});f.advance();f.inventory(['keep'],{pending});
    assert.equal(f.sync.records.get('old-near').removed,false,JSON.stringify(pending));
  }
  const f=fixture();f.sync.records.get('hidden').sourceLayout='other';
  f.inventory(['keep']);f.advance();f.inventory(['keep']);
  assert.equal(f.sync.records.get('old-near').removed,false);
});
test('switching instruments leaves hidden sources intact and later reconciles their missed deletion',()=>{
  const f=fixture();f.inventory(['keep'],{complete:true});f.advance();f.inventory(['keep'],{complete:true});
  assert.equal(f.sync.records.get('hidden').removed,false);
  const read=()=>f.sync.acceptSnapshot({sources:[],series:[],readStartedAt:1800000010000,
    inventory:{scope,complete:true,symbols:[{symbol:SPX,complete:true,ids:[]}]}});
  read();assert.equal(f.sync.records.get('hidden').removed,false);
  f.advance();f.sync.acceptSnapshot({sources:[],series:[],readStartedAt:1800000020000,
    inventory:{scope,complete:true,symbols:[{symbol:SPX,complete:true,ids:[]}]}});
  assert.equal(f.sync.records.get('hidden').removed,true);
});
test('unscoped local edits trigger a fresh page read without authorizing a source mutation',()=>{
  let refreshes=0;const sync=new CandleLevelSync({getConfig:()=>config,onNeedBars:()=>refreshes++});
  assert.equal(sync.acceptSource('new',source(NAS),{local:true}),false);
  assert.equal(refreshes,1);assert.equal(sync.records.size,0);
});
test('extractor reports only bounded absent-tool save blockers and keeps every other readiness veto',()=>{
  for(const failure of ['none','inflight','group','present','loading','unknown','unsaved']) {
    const synchronizer={hasPendingLoadRequests:()=>failure==='loading',hasPendingSaveRequests:()=>true,
      _pendingSaveRequestsCounter:failure==='inflight'?1:0,
      _invalidatedLineToolsAndStudyStubs:new Map([['hidden',{}]]),
      _invalidatedLineToolGroups:new Map(failure==='group'?[['group',{}]]:[]),
      _migratedSharedLineToolsDuplicates:new Set()};
    if(failure==='unknown')delete synchronizer._pendingSaveRequestsCounter;
    const main={symbol:()=>NAS,interval:()=> '1',isLoading:()=>false,
      bars:()=>({firstIndex:()=>0,lastIndex:()=>-1})};
    const model={mainSeries:()=>main,dataSourceForId:()=>failure==='present'?{}:null,
      dataSources:()=>failure==='unsaved'?[{serverUpdateTime:()=>0}]:[]};
    global.window={_exposed_chartWidgetCollection:{getAll:()=>[{isReady:()=>true,
      lineToolsSynchronizer:()=>synchronizer,model:()=>model}]}};
    try {
      const row=snapshotCandlePage(undefined,{scope,selective:true}).inventory.symbols[0];
      assert.equal(row.complete,false);
      assert.deepEqual(row.pendingSaveIds,failure==='none'?['hidden']:undefined,failure);
    }finally{delete global.window;}
  }
});
