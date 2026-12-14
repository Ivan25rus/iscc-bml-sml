const fs = require('fs');
const path = require('path');
const { createHash } = require('crypto');
const { isDeepStrictEqual } = require('util');
const {JournalIndex, isEntryPlan, usesJournalChanges, changeFile, loadEntryPlans, appendEntryPlansSync} = require('../entryPlanJournal');
const independentEntryOperations = ['entry-protection', 'entry-close', 'entry-partial-close'];
function isIndependentEntryControl(record) {
  return independentEntryOperations.includes(record.operation) && record.payload?.independentAccountControls === true;
}
function uncertain(result) {
  if (result.status !== 'unknown') return false;
  const primary = result.accountResults?.[result.primaryAccount];
  return !primary || primary.status === 'unknown';
}

// Write intent before transmission. Unknown commands block their ticket across restarts.
class CommandJournal {
  constructor(file, {asyncWrites=false}={}) {
    this.file = file;
    this.asyncWrites = asyncWrites;
    if(asyncWrites)require('../journalWriter').warm(file);
    this.records = usesJournalChanges(file) ? [...loadEntryPlans(file).records.values()]
      : fs.existsSync(file) ? JSON.parse(fs.readFileSync(file, 'utf8')) : [];
    if (!Array.isArray(this.records)) throw Error('Повреждён журнал команд MT5');
    if(asyncWrites)this.prepared=require('../journalWriter').prepareJournal(file).catch(()=>{});
  }
  prepareEntryPlans() {
    if(this.asyncWrites)return require('../journalWriter').prepareJournal(this.file+'.entry-plans.json').catch(()=>{});
  }
  lookup() {
    if (this.index?.rows===this.records && this.index.count===this.records.length) return this.index;
    return this.index=new JournalIndex(this.records);
  }
  save(changes) {
    if (this.asyncWrites) return require('../journalWriter').writeJournal(this.file,changes,changes ? undefined : this.records);
    if (usesJournalChanges(this.file) && (!isEntryPlan(this.file) || fs.existsSync(changeFile(this.file))))
      return appendEntryPlansSync(this.file, changes ?? this.records);
    fs.mkdirSync(path.dirname(this.file), {recursive:true});
    const temporary = this.file + '.tmp';
    const fd = fs.openSync(temporary, 'w', 0o600);
    try {
      const updates=new Map((changes || []).map(row=>[row.id,row]));
      fs.writeFileSync(fd, JSON.stringify(this.records.map(row=>updates.get(row.id) || row)));
      fs.fsyncSync(fd);
    } finally { fs.closeSync(fd); }
    fs.renameSync(temporary, this.file);
    const directory = fs.openSync(path.dirname(this.file), 'r');
    try { fs.fsyncSync(directory); } finally { fs.closeSync(directory); }
  }
  async run(operation, payload, send) {
    const {expiresAt, ...core} = payload;
    const digest = createHash('sha256').update(JSON.stringify({operation,...core})).digest('hex');
    const index=this.lookup();
    const previous = index.byId.get(payload.id);
    if (previous) {
      if (previous.digest !== digest) return {status:'rejected',reason:'Номер команды уже использован с другими параметрами'};
      return previous.result;
    }
    const independent=isIndependentEntryControl({operation,payload});
    if (index.byTicket.get(payload.ticket)?.some(x => uncertain(x.result)
      && !(independent && isIndependentEntryControl(x)))) {
      return {status:'unknown',reason:'Есть неподтверждённая команда для этой позиции. Проверь MT5 и журнал команд; повтор заблокирован.'};
    }
    const record = {id:payload.id, operation, ticket:payload.ticket, symbol:payload.symbol, payload:core,
      digest, at:Date.now(), result:{status:'unknown',reason:'Команда сохранена перед отправкой; требуется подтверждение MT5'}};
    this.records.push(record);
    index.add(record);
    let journalTiming;
    try { journalTiming=await this.save([record]); } catch (error) { this.records.splice(this.records.indexOf(record),1); this.index=null; throw error; }
    try { const result = await send(journalTiming); if(!record.revokedBy)record.result=result; }
    catch (error) { if(!record.revokedBy)record.result = {status:'unknown',reason:error.message}; }
    record.updatedAt = Date.now();
    try { await this.save([record]); } catch {
      record.result = {status:'unknown',reason:'Не удалось сохранить ответ. Проверь MT5; повтор заблокирован.'};
    }
    return record.result;
  }
  async reconcile(receipt, {ticket,id,skipIndependentEntryControls=false} = {}) {
    const rows=id!==undefined ? [this.lookup().byId.get(id)].filter(Boolean)
      : ticket!==undefined ? this.lookup().byTicket.get(ticket) || [] : this.records;
    for (const record of rows.filter(x => x.result.status === 'unknown'
      && !(skipIndependentEntryControls && isIndependentEntryControl(x))
      && (ticket===undefined || x.ticket===ticket) && (id===undefined || x.id===id))) {
      const previous=record.result;
      if(previous.status!=='unknown')continue;
      const result = await receipt(record.id);
      if (record.result===previous && result && !isDeepStrictEqual(result,previous) && (['ok','rejected'].includes(result.status)
        || result.status==='unknown' && result.independentAccountControls===true && record.payload?.independentAccountControls===true)) {
        this.savingReceipts ||= new WeakSet();
        if (this.savingReceipts.has(record)) continue;
        this.savingReceipts.add(record);
        try {
          const updatedAt=Date.now();
          await this.save([{...record,result,updatedAt}]);
          if (record.result===previous) Object.assign(record,{result,updatedAt});
        } finally { this.savingReceipts.delete(record); }
      }
    }
  }
}
module.exports = {CommandJournal,isIndependentEntryControl};
