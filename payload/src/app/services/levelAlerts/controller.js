const SYMBOLS=['USTEC','SPX500'];
const BUILTINS=[{id:'Glass',name:'Glass · звонкий'},{id:'Ping',name:'Ping · короткий'},{id:'Pop',name:'Pop · мягкий'},{id:'Tink',name:'Tink · тихий'}];
const defaults=()=>({version:1,instruments:{USTEC:{enabled:true,sound:'Glass',volume:40},SPX500:{enabled:true,sound:'Ping',volume:40}},customSounds:[]});
function normalizeConfig(value) {
  if(!value || value.version!==1 || !value.instruments)throw Error('Некорректные настройки уведомлений');
  const customSounds=(value.customSounds || []).map(row=>{
    if(!/^custom-[a-f0-9]{64}$/.test(row.id) || !/^[a-f0-9]{64}\.(wav|mp3|aiff|m4a)$/.test(row.file)
      || typeof row.name!=='string' || row.name.length>120)throw Error('Некорректный свой звук');
    return {id:row.id,file:row.file,name:row.name};
  });
  if(customSounds.length>8 || new Set(customSounds.map(row=>row.id)).size!==customSounds.length)throw Error('Слишком много своих звуков');
  const sounds=new Set([...BUILTINS,...customSounds].map(row=>row.id)),instruments={};
  for(const symbol of SYMBOLS){
    const row=value.instruments[symbol];
    if(typeof row?.enabled!=='boolean' || !sounds.has(row.sound) || !Number.isInteger(row.volume) || row.volume<0 || row.volume>100)
      throw Error('Проверь звук и громкость от 0 до 100');
    instruments[symbol]={enabled:row.enabled,sound:row.sound,volume:row.volume};
  }
  return {version:1,instruments,customSounds};
}

// The existing LT approach event owns the zone latch and quote freshness.
// No quote subscription, polling, timer or broker adapter is created here.
function createController({read,write,getCurrent,play,cancel,show,schedule=setImmediate,log=()=>{},clock=Date.now}) {
  let config=defaults(),closed=false,error=null,tail=Promise.resolve();
  // Remain silent until saved checkboxes have been loaded.
  config.instruments.USTEC.enabled=config.instruments.SPX500.enabled=false;
  const pending=new Map(),lastSignal=new Map();
  function record(event,symbol){try{Promise.resolve(log(event,symbol)).catch(()=>{});}catch{}}
  function currentState(symbol){try{return getCurrent(symbol);}catch{record('state-unavailable',symbol);return null;}}
  function view(){return {status:'ok',config:JSON.parse(JSON.stringify(config)),sounds:[...BUILTINS,...config.customSounds].map(({id,name})=>({id,name})),error};}
  function persist(){const snapshot=JSON.parse(JSON.stringify(config));const task=tail.catch(()=>{}).then(()=>write(snapshot));tail=task;return task;}
  function approach(value) {
    const symbol=value?.ticker,row=config.instruments[symbol];
    if(closed || !row?.enabled || !value.near || pending.has(symbol))return;
    const token={};pending.set(symbol,token);
    schedule(()=>{
      if(pending.get(symbol)!==token)return;
      pending.delete(symbol);
      if(closed || !config.instruments[symbol]?.enabled)return;
      const now=clock(),previous=lastSignal.get(symbol);
      if(previous!==undefined && now>=previous && now-previous<5000)return;
      const current=currentState(symbol);
      if(!current?.near || current.key!==value.key || current.level!==value.level)return;
      lastSignal.set(symbol,now);
      try {show(current);}catch {record('notification-failed',symbol);}
      try {
        const selected=config.instruments[symbol];
        if(selected.volume>0)Promise.resolve(play(selected.sound,selected.volume,symbol,config.customSounds)).catch(()=>record('sound-failed',symbol));
        record('approach',symbol);
      } catch {record('sound-failed',symbol);}
    });
  }
  const ready=Promise.resolve().then(read).then(saved=>{
    if(closed)return;
    config=normalizeConfig(saved || defaults());
    for(const symbol of SYMBOLS)approach(currentState(symbol));
  }).catch(()=>{error='Не удалось прочитать настройки. Уведомления выключены; выбери настройки заново.';});
  return {
    ready,approach,
    async get(){await ready;return view();},
    async update(symbol,patch) {
      await ready;
      if(closed || !SYMBOLS.includes(symbol) || !patch || Object.keys(patch).some(key=>!['enabled','sound','volume'].includes(key)))throw Error('Некорректная настройка');
      const previous=config.instruments[symbol];
      config=normalizeConfig({...config,instruments:{...config.instruments,[symbol]:{...previous,...patch}}});
      error=null;
      if(!config.instruments[symbol].enabled){pending.delete(symbol);lastSignal.delete(symbol);cancel(symbol);}
      if(!previous.enabled && config.instruments[symbol].enabled)approach(currentState(symbol));
      try {await persist();}catch {throw Error('Не удалось сохранить. Изменения действуют до перезапуска ISCC.');}
      return view();
    },
    async addSound(sound) {
      await ready;
      const existing=config.customSounds.find(row=>row.id===sound.id);
      if(!existing){config=normalizeConfig({...config,customSounds:[...config.customSounds,sound]});await persist();}
      return view();
    },
    async preview(sound,volume) {
      await ready;
      normalizeConfig({...config,instruments:{...config.instruments,USTEC:{enabled:false,sound,volume}}});
      if(closed)throw Error('ISCC закрывается');
      if(volume===0)return {status:'ok',silent:true};
      await play(sound,volume,'preview',config.customSounds);
      return {status:'ok'};
    },
    stop(){cancel();},
    close(){closed=true;pending.clear();lastSignal.clear();cancel();}
  };
}
module.exports={SYMBOLS,BUILTINS,defaults,normalizeConfig,createController};
