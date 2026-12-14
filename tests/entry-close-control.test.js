const test=require('node:test');
const assert=require('node:assert/strict');
const {EntryCloseControl,liveEntryCloseConfirmation,pendingEntryCloseConfirmation}=require('../payload/src/app/services/mt5-vps/entryCloseControl');
const {entryClosePrices}=require('../payload/src/app/services/mt5-vps/entryControlState');
const open=()=>({id:'entry-a',symbol:'USTEC',side:'buy',executionPolicy:'hybrid-market-limit-v1',
  hasOpenPositions:true,positionsConfirmed:true,phase:'completed'});
test('Close price uses confirmed fills weighted by volume and hides incomplete prices',()=>{
  const fill=(fillPrice,filledVolume)=>({status:'ok',operation:'close',fillPrice,filledVolume});
  const result={accountResults:{
    900000003:{status:'ok',positions:[fill(3652.15,6),fill(3652.25,2)]},
    900000004:{status:'ok',positions:[fill(3652.15,6),fill(0,2)]},
    900000005:{status:'unknown',positions:[fill(3652.15,6)]}
  }};
  assert.deepEqual(entryClosePrices(result),{900000003:'3652,175'});
});
test('The close button reports the recovered example price in the confirmation',async()=>{
  const {readFileSync}=require('node:fs');
  const {runInNewContext}=require('node:vm');
  const source=readFileSync(require.resolve('../reference/renderer-functions.js.txt'),'utf8');
  const entry=open(),toasts=[];
  const context={
    chunkEntriesByKey:new Map([['gold',entry]]),
    chunkCloseControl:new EntryCloseControl(),chunkEntryBusy:new Set(),chunkEntryStopBusy:new Set(),
    chunkCloseConfirmations:new Map(),chunkCloseInFlight:new Set(),chunkCloseUnknown:new Set(),
    ipcRenderer:{invoke:async()=>({status:'ok',entry:{...entry,hasOpenPositions:false},accountResults:{
      900000004:{status:'ok',positions:[{status:'ok',operation:'close',filledVolume:6,fillPrice:3652.15}]}
    }})},
    paintChunkEntry(){},releaseChunkEntryAfterClose(){},entryClosePrices,
    displayMT5Account:id=>id==='900000004'?'Example':id,toast:message=>toasts.push(message)
  };
  runInNewContext(source.slice(source.indexOf('async function closeChunkPosition('),source.indexOf('function releaseChunkEntryAfterClose(')),context);
  await context.closeChunkPosition('gold',entry.id);
  assert.deepEqual(toasts,['Весь набор закрыт. Example по 3652,15']);
});
test('A durable account close is displayed while its peer and the group receipt are pending',()=>{
  const entry={...open(),accountExecution:'independent-v5',accounts:{900000003:{filledVolume:134,closurePending:'request'},900000004:{filledVolume:3.4}}};
  assert.equal(liveEntryCloseConfirmation(entry),null);
  entry.accounts[900000004].positionsClosed=true;
  assert.deepEqual(liveEntryCloseConfirmation(entry),{caption:'Подтверждено 1 из 2',
    detail:'Ожидаем итоговое подтверждение команды закрытия от VPS.',accounts:'900000003 · сверяется\n900000004 · закрыто'});
  assert.equal(entry.hasOpenPositions,true);
});
test('Deferred or missing position fields retain the positively observed close control',()=>{
  const c=new EntryCloseControl(),entry=open();assert.deepEqual(c.state(entry),{visible:true,disabled:false,checking:false});
  assert.deepEqual(c.state({...entry,hasOpenPositions:null,positionsConfirmed:false,lifecycleDeferred:true}),{visible:true,disabled:false,checking:true});
  const missing={...entry};delete missing.hasOpenPositions;delete missing.positionsConfirmed;
  assert.deepEqual(c.state(missing),{visible:true,disabled:false,checking:true});
  assert.deepEqual(c.state(entry),{visible:true,disabled:false,checking:false});
});
test('Read errors retain a close action for the existing fresh backend check',()=>{
  const c=new EntryCloseControl();c.state(open());
  for(const patch of [{_readError:'No current status'},{phase:'unknown'},{hasOpenPositions:false,positionsConfirmed:true}])
    assert.deepEqual(c.state({...open(),...patch}),{visible:true,disabled:false,checking:true});
});
test('Busy, unknown close receipts and pending protection keep the circle visible while blocking duplicate actions',()=>{
  for(const patch of [{busy:true},{stopping:true},{closeUnknown:true}]){
    const c=new EntryCloseControl();assert.deepEqual(c.state(open(),patch),{visible:true,disabled:true,checking:false});
  }
  for(const patch of [{protectionPending:'one'},{closurePending:'two'}]){
    const c=new EntryCloseControl();assert.equal(c.state({...open(),...patch}).visible,true);
    assert.equal(c.state({...open(),...patch}).disabled,true);
  }
});
test('Definite full-close proof removes presentation evidence',()=>{
  for(const patch of [{positionLifecycle:'closed'},{positionsClosed:true}]){
    const c=new EntryCloseControl();c.state(open());
    assert.equal(c.state({...open(),...patch}).visible,false);assert.equal(c.knownOpen.size,0);
    assert.equal(c.state({...open(),hasOpenPositions:null,positionsConfirmed:false}).visible,false);
  }
});
test('Independent account controls retain a fresh close action after an unknown peer receipt',()=>{
  const c=new EntryCloseControl(),entry={...open(),independentAccountControls:true,phase:'unknown',
    accounts:{'900000001':{closurePending:'old'}}};
  assert.deepEqual(c.state(entry,{closeUnknown:true}),{visible:true,disabled:false,checking:true});
  assert.equal(c.state(entry,{closeUnknown:true,busy:true}).disabled,true);
  assert.equal(c.state({...entry,closurePending:'legacy'},{closeUnknown:true}).disabled,true);
});
test('Historical fills alone cannot invent a live close control',()=>{
  const c=new EntryCloseControl();
  assert.equal(c.state({...open(),hasOpenPositions:null,positionsConfirmed:false,accounts:{'900000001':{filledVolume:.8}}}).visible,false);
  assert.equal(c.state(null).visible,false);
  assert.equal(c.state({...open(),executionPolicy:'ordinary-limit'}).visible,false);
});
test('Presentation evidence is isolated by entry ID and broker symbol',()=>{
  const c=new EntryCloseControl();c.state(open());
  assert.equal(c.state({...open(),id:'entry-b',hasOpenPositions:null}).visible,false);
  assert.equal(c.state({...open(),symbol:'SPX500',hasOpenPositions:null}).visible,false);
});
test('Presentation bookkeeping never overwrites broker uncertainty',()=>{
  const c=new EntryCloseControl();c.state(open());
  const entry={...open(),hasOpenPositions:null,positionsConfirmed:false,_readError:'unavailable'};
  const before=JSON.stringify(entry);c.state(entry);assert.equal(JSON.stringify(entry),before);
});
test('Releasing a card clears its retained handle',()=>{
  const c=new EntryCloseControl();c.state(open());c.forget('entry-a');
  assert.equal(c.state({...open(),hasOpenPositions:null}).visible,false);
  c.state(open());c.clear();assert.equal(c.knownOpen.size,0);
});

function closeReceipt() {
  const entry={...open(),accounts:{900000001:{},900000003:{},900000004:{},900000005:{}},children:[
    {positions:{900000004:{ticket:'501',volume:.7}}}
  ]};
  const pending={status:'unknown',reason:'Broker has not confirmed every owned position fully closed',positions:[
    {status:'ok',operation:'close',ticket:'501',retcode:10009,providerOrderId:'601',filledVolume:.7,fillPrice:0}
  ]};
  const result={id:'close-id',entryId:entry.id,status:'unknown',independentAccountControls:true,
    accountResults:{900000001:{status:'ok'},900000003:{status:'ok'},900000004:pending,900000005:{status:'ok'}}};
  return {entry,result,pending};
}

test('Known completed accounts and an accepted ticket awaiting full-exit proof are reported separately',()=>{
  const {entry,result,pending}=closeReceipt();
  assert.deepEqual(pendingEntryCloseConfirmation(entry,result),{
    caption:'Закрыто 3 из 4',detail:'Закрыто 3 из 4 · 900000004 сверяется',
    accounts:'900000001 · закрыто\n900000003 · закрыто\n900000004 · сверяется\n900000005 · закрыто'
  });
  pending.reason='Absent owned position has no definite broker full-exit proof: waiting for MT5';
  result.accountResults['900000005'].noPosition=true;
  assert.equal(pendingEntryCloseConfirmation(entry,result).detail,'Закрыто 2 из 3 · 900000004 сверяется');
});

test('A rejected, mismatched, or partly accepted close remains uncertain rather than accepted for confirmation',()=>{
  for(const mutate of [
    ({result})=>{result.entryId='another-entry';},
    ({result})=>{result.closePercent=50;},
    ({result})=>{delete result.accountResults['900000001'];},
    ({pending})=>{pending.status='rejected';},
    ({pending})=>{pending.reason='Broker connection lost';},
    ({pending})=>{pending.positions[0].filledVolume=.3;},
    ({pending})=>{pending.positions[0].ticket='502';},
    ({pending})=>{pending.positions[0].retcode=10025;},
    ({pending})=>{pending.positions[0].providerOrderId='0';},
    ({entry})=>{entry.children.push({positions:{900000004:{ticket:'502',volume:.2}}});}
  ]) {
    const fixture=closeReceipt();mutate(fixture);
    assert.equal(pendingEntryCloseConfirmation(fixture.entry,fixture.result),null);
  }
});
