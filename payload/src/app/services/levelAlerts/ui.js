const priceText = new Intl.NumberFormat('ru-RU', { maximumFractionDigits: 8 });
const dateText = new Intl.DateTimeFormat('ru-RU', {
  month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', timeZone: 'America/New_York'
});

let onWarning = () => {};

function mount(ipc, toolbar) {
  if (document.getElementById('level-alerts-button')) return;
  const make = (tag, text, parent) => {
    const item = document.createElement(tag);
    if (text) item.textContent = text;
    parent?.append(item);
    return item;
  };
  const launch = make('button', 'Уведомления', toolbar);
  launch.id = 'level-alerts-button';
  let dialog, history, historyStatus, request = 0, latestId;

  async function showHistory() {
    const revision = ++request;
    try {
      const entries = await ipc.invoke('tv-listener:level-warning-history');
      if (revision !== request || !dialog.open) return;
      const list = document.createDocumentFragment();
      for (const entry of entries) {
        const row = make('li', null, list);
        make('strong', entry.symbol, row);
        const timestamp = make('time', dateText.format(entry.at), row);
        timestamp.dateTime = new Date(entry.at).toISOString();
        timestamp.title = 'Время Нью-Йорка';
        const prices = `ТВ ${priceText.format(entry.referencePrice)} → MT5 ${priceText.format(entry.mappedPrice)}`;
        const difference = priceText.format(Math.abs(entry.mappedPrice - entry.referencePrice));
        make('span', `${prices} · ${difference} п.`, row);
      }
      history.replaceChildren(list);
      historyStatus.textContent = entries.length ? '' : 'Расхождений пока нет.';
    } catch {
      if (revision === request && dialog.open) historyStatus.textContent = 'История недоступна.';
    }
  }

  onWarning = id => {
    if (id === latestId) return;
    latestId = id;
    if (dialog?.open) void showHistory();
  };

  launch.onclick=async()=>{
    if (dialog) {
      if (!dialog.open) dialog.showModal();
      void showHistory();
      return;
    }
    dialog=make('dialog');dialog.id='level-alerts-settings';
    dialog.setAttribute('aria-labelledby', 'level-alerts-title');
    const header = make('header', null, dialog);
    make('h2', 'Уведомления', header).id = 'level-alerts-title';
    const close = make('button', '×', header);
    close.type = 'button';
    close.setAttribute('aria-label', 'Закрыть');
    close.onclick = () => dialog.close();
    make('h3', 'Расхождения уровней', dialog);
    historyStatus = make('p', 'Загружаю историю…', dialog);
    historyStatus.id = 'level-warning-history-status';
    historyStatus.setAttribute('role', 'status');
    history = make('ul', null, dialog);
    history.id = 'level-warning-history';
    history.setAttribute('aria-label', 'История расхождений уровней');

    const preferences = make('details', null, dialog);
    preferences.id = 'level-alert-preferences';
    make('summary', 'Звуковые сигналы', preferences);
    make('p', 'При приближении к уровню на 2 × люфт LT.', preferences);
    const status=make('p','Загружаю настройки…',preferences);status.id='level-alerts-status';status.setAttribute('role','status');
    const rows=new Map();
    let sounds=[];
    function fillSounds() {
      for(const row of rows.values()){
        const value=row.sound.value;row.sound.replaceChildren();
        for(const sound of sounds){const option=make('option',sound.name,row.sound);option.value=sound.id;}
        if(sounds.some(sound=>sound.id===value))row.sound.value=value;
      }
    }
    async function update(ticker,changes) {
      const row=rows.get(ticker),revision=++row.revision;
      status.textContent='Сохраняю…';
      try {
        const result=await ipc.invoke('level-alerts:update',{ticker,changes});
        if(result.status!=='ok')throw Error(result.reason || 'Не удалось сохранить');
        if(row.revision===revision)status.textContent='';
      }catch(error){status.textContent=error.message;}
    }
    for(const [ticker,label] of [['USTEC','Nasdaq'],['SPX500','SPX']]) {
      const box=make('fieldset',null,preferences);make('legend',label,box);
      const toggleLabel=make('label',null,box);toggleLabel.className='alert-toggle';
      const enabled=make('input',null,toggleLabel);enabled.type='checkbox';enabled.id='level-alert-enabled-'+ticker;enabled.disabled=true;
      make('span','Уведомлять',toggleLabel);
      const sound=make('select',null,box);sound.id='level-alert-sound-'+ticker;sound.setAttribute('aria-label','Звук '+label);sound.disabled=true;
      const volumeLine=make('label',null,box);volumeLine.className='alert-volume';make('span','Громкость',volumeLine);
      const volume=make('input',null,volumeLine);volume.type='range';volume.min='0';volume.max='100';volume.step='5';volume.id='level-alert-volume-'+ticker;volume.setAttribute('aria-label','Громкость '+label);volume.disabled=true;
      const output=make('output','40%',volumeLine);
      const buttons=make('div',null,box);buttons.className='alert-buttons';
      const preview=make('button','Прослушать',buttons);preview.id='level-alert-preview-'+ticker;preview.disabled=true;
      const choose=make('button','Свой звук…',buttons);choose.id='level-alert-file-'+ticker;choose.disabled=true;
      choose.title='WAV, MP3, AIFF или M4A, до 8 секунд и 8 МБ';
      const row={enabled,sound,volume,output,preview,choose,revision:0};rows.set(ticker,row);
      enabled.onchange=()=>update(ticker,{enabled:enabled.checked});
      sound.onchange=()=>update(ticker,{sound:sound.value});
      volume.oninput=()=>{output.textContent=volume.value+'%';};
      volume.onchange=()=>update(ticker,{volume:Number(volume.value)});
      preview.onclick=async()=>{
        preview.disabled=true;
        try {
          const result=await ipc.invoke('level-alerts:preview',{sound:sound.value,volume:Number(volume.value)});
          if(result.status!=='ok')throw Error(result.reason || 'Звук недоступен');
          status.textContent=result.silent?'Громкость 0% — звук выключен.':'';
        }catch(error){status.textContent=error.message;}finally{preview.disabled=false;}
      };
      choose.onclick=async()=>{
        choose.disabled=true;const revision=row.revision;
        try {
          const result=await ipc.invoke('level-alerts:choose-sound');
          if(result.status==='cancelled')return;
          if(result.status!=='ok')throw Error(result.reason || 'Не удалось выбрать файл');
          sounds=result.sounds;fillSounds();
          if(row.revision===revision){sound.value=result.selected;await update(ticker,{sound:result.selected});}
        }catch(error){status.textContent=error.message;}finally{choose.disabled=false;}
      };
    }
    const stop=make('button','Остановить звук',preferences);stop.id='level-alert-stop';stop.onclick=()=>ipc.invoke('level-alerts:stop').catch(()=>{});
    document.body.append(dialog);dialog.showModal();
    void showHistory();
    try {
      const result=await ipc.invoke('level-alerts:get');
      if(result.status!=='ok')throw Error(result.reason || 'Настройки недоступны');
      sounds=result.sounds;fillSounds();
      for(const [ticker,row] of rows){
        const config=result.config.instruments[ticker];row.enabled.checked=config.enabled;row.sound.value=config.sound;row.volume.value=String(config.volume);row.output.textContent=config.volume+'%';
        for(const control of [row.enabled,row.sound,row.volume,row.preview,row.choose])control.disabled=false;
      }
      status.textContent=result.error || '';
    }catch(error){status.textContent=error.message;}
  };
}
module.exports = { mount, refreshHistory: id => onWarning(id) };
