const test=require('node:test');
const assert=require('node:assert/strict');
const {CommandJournal}=require('../payload/src/app/services/mt5-vps/commandJournal');
function fixture() {
  const journal=Object.create(CommandJournal.prototype);
  journal.records=[{id:'old',ticket:'entry:old',result:{status:'unknown'}},
    {id:'current',ticket:'entry:current',result:{status:'unknown'}}];
  journal.save=async()=>{};
  return journal;
}
test('Failed receipt persistence leaves the ticket blocked until a durable confirmation',async()=>{
  const journal=fixture();
  journal.save=async()=>{throw Error('ENOSPC');};
  await assert.rejects(journal.reconcile(async()=>({status:'ok'}),{id:'current'}),/ENOSPC/);
  journal.save=async()=>{};
  let sends=0;
  const run=()=>journal.run('close',{ticket:'entry:current',id:'next'},async()=>{sends++;return {status:'ok'};});
  assert.equal((await run()).status,'unknown');
  assert.equal(sends,0);
  await journal.reconcile(async()=>({status:'ok'}),{id:'current'});
  assert.equal((await run()).status,'ok');
  await run();
  assert.equal(sends,1);
});
test('Scoped reconciliation never reads or releases unrelated unknown commands',async()=>{
  const journal=fixture(),seen=[];
  await journal.reconcile(async id=>{seen.push(id);if(id==='old')throw Error('Unrelated receipt unavailable');return {status:'ok'};},{ticket:'entry:current'});
  assert.deepEqual(seen,['current']);
  assert.equal(journal.records[0].result.status,'unknown');
  assert.equal(journal.records[1].result.status,'ok');
});
test('Unknown current-scope receipt remains unknown, and no other scope is reconciled',async()=>{
  const journal=fixture(),seen=[];
  await journal.reconcile(async id=>{seen.push(id);return {status:'unknown'};},{ticket:'entry:current'});
  assert.deepEqual(seen,['current']);assert.ok(journal.records.every(row=>row.result.status==='unknown'));
});
test('Default reconciliation still reads all unknown commands',async()=>{
  const journal=fixture(),seen=[];
  await journal.reconcile(async id=>{seen.push(id);return {status:'rejected'};});
  assert.deepEqual(seen,['old','current']);assert.ok(journal.records.every(row=>row.result.status==='rejected'));
});
test('Read-only receipt refresh does not rewrite an identical unknown or replace a newer result',async()=>{
  const journal=fixture(),seen=[];
  const current=journal.records[1];
  current.payload={independentAccountControls:true};
  current.result={status:'unknown',independentAccountControls:true};
  let saves=0;
  journal.save=async()=>{saves++;};
  await journal.reconcile(async id=>{seen.push(id);return {...current.result};},{id:'current'});
  assert.deepEqual(seen,['current']);assert.equal(saves,0);
  let finish;
  const old=journal.reconcile(()=>new Promise(resolve=>{finish=resolve;}),{id:'current'});
  await journal.reconcile(async()=>({status:'ok'}),{id:'current'});
  finish({status:'rejected'});await old;
  assert.deepEqual(current.result,{status:'ok'});assert.equal(saves,1);
});
