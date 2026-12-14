const fs = require('node:fs');
const path = require('node:path');

const isEntryPlan = file => file.endsWith('.entry-plans.json');
const usesJournalChanges = file => isEntryPlan(file) || /^mt5-command-journal(?:-\d+)?\.json$/.test(path.basename(file));
const changeFile = file => file + '.changes';

// IDs and tickets are immutable. Keep references so receipt updates remain visible.
class JournalIndex {
  constructor(rows) {
    this.rows=rows;
    this.count=0;
    this.byId=new Map();
    this.byTicket=new Map();
    for (const row of rows) this.add(row);
  }
  add(row) {
    if (!this.byId.has(row.id)) this.byId.set(row.id,row);
    if (!this.byTicket.has(row.ticket)) this.byTicket.set(row.ticket,[]);
    this.byTicket.get(row.ticket).push(row);
    this.count++;
  }
}

function loadEntryPlans(file) {
  const snapshot = fs.existsSync(file) ? JSON.parse(fs.readFileSync(file, 'utf8')) : [];
  if (!Array.isArray(snapshot)) throw Error('Повреждён журнал команд MT5');
  const records = new Map(snapshot.map(row => [row.id, row]));
  let bytes;
  try { bytes = fs.readFileSync(changeFile(file)); }
  catch (error) {
    if (error.code !== 'ENOENT') throw error;
    return {records, validBytes:0, size:0};
  }
  // A complete line is one batch. A crash during append can only tear the final line.
  const validBytes = bytes.lastIndexOf(10) + 1;
  // Decode one durable batch at a time, keeping only the latest row per ID.
  for (let start=0; start<validBytes;) {
    const end=bytes.indexOf(10,start);
    const batch = JSON.parse(bytes.toString('utf8',start,end));
    if (!Array.isArray(batch) || batch.some(row => typeof row?.id !== 'string' || !row.result))
      throw Error('Повреждён журнал команд MT5');
    for (const row of batch) records.set(row.id, row);
    start=end+1;
  }
  return {records, validBytes, size:bytes.length};
}

function changeBatch(changes) {
  if (!Array.isArray(changes) || !changes.length) throw Error('Missing entry plan journal changes');
  return JSON.stringify(changes) + '\n';
}

function appendEntryPlanBatch(file, state, text) {
  const directory = path.dirname(file);
  if (!state.directorySynced) fs.mkdirSync(directory, {recursive:true, mode:0o700});
  const fd = fs.openSync(changeFile(file), 'a', 0o600);
  try {
    if (state.validBytes !== state.size) fs.ftruncateSync(fd, state.validBytes);
    fs.writeFileSync(fd, text);
    fs.fsyncSync(fd);
  } finally { fs.closeSync(fd); }
  if (!state.directorySynced) {
    const parent = fs.openSync(directory, 'r');
    try { fs.fsyncSync(parent); } finally { fs.closeSync(parent); }
    state.directorySynced = true;
  }
  state.size = state.validBytes += Buffer.byteLength(text);
}

function appendEntryPlansSync(file, changes) {
  appendEntryPlanBatch(file, loadEntryPlans(file), changeBatch(changes));
}

module.exports = {JournalIndex, isEntryPlan, usesJournalChanges, changeFile, loadEntryPlans, changeBatch, appendEntryPlanBatch, appendEntryPlansSync};
