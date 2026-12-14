const fs=require('fs').promises;
const path=require('path');
const {createController}=require('./controller');
const {createAudio,importSound}=require('./audio');
function register({app,ipcMain,getCurrent}) {
  const {Notification,dialog}=require('electron');
  const root=app.getPath('userData'),file=path.join(root,'config','level-alerts.json'),directory=path.join(root,'level-alerts','sounds');
  const audio=createAudio({directory}),notifications=new Set();
  const log=(event,ticker)=>require('../mt5-vps/diagnosticLog').diagnosticLog.append(path.join(root,'logs','level-alerts.jsonl'),{at:new Date().toISOString(),event,ticker});
  const controller=createController({
    getCurrent,
    read:()=>fs.readFile(file,'utf8').then(JSON.parse).catch(error=>{if(error.code==='ENOENT')return null;throw error;}),
    write:async value=>{await fs.mkdir(path.dirname(file),{recursive:true,mode:0o700});await fs.writeFile(file+'.tmp',JSON.stringify(value,null,2)+'\n',{mode:0o600});await fs.rename(file+'.tmp',file);},
    play:audio.play,cancel:audio.cancel,log,
    show:value=>{
      if(!Notification?.isSupported?.())return;
      const name=value.ticker==='USTEC'?'Nasdaq':'SPX';
      const message=new Notification({title:name+' · рядом с уровнем',body:`Уровень ${value.level} · зона ±${Number(value.threshold.toFixed(4))} п. · люфт ×2`,silent:true});
      message.on('failed',()=>{notifications.delete(message);log('banner-failed',value.ticker);});
      message.on('close',()=>notifications.delete(message));
      while(notifications.size>=8){const old=notifications.values().next().value;notifications.delete(old);old.close();}
      notifications.add(message);message.show();
    }
  });
  const handle=(channel,fn)=>ipcMain.handle(channel,async(...args)=>{try{return await fn(...args);}catch(error){return {status:'rejected',reason:error.message};}});
  handle('level-alerts:get',()=>controller.get());
  handle('level-alerts:update',(_event,value)=>controller.update(value?.ticker,value?.changes));
  handle('level-alerts:preview',(_event,value)=>controller.preview(value?.sound,value?.volume));
  handle('level-alerts:stop',()=>{controller.stop();return {status:'ok'};});
  let choosing=false;
  handle('level-alerts:choose-sound',async()=>{
    if(choosing)return {status:'cancelled'};choosing=true;
    try {
      const current=await controller.get();
      if(current.config.customSounds.length>=8)throw Error('Можно добавить не больше 8 своих звуков');
      const result=await dialog.showOpenDialog({title:'Выбрать короткий звук уведомления',properties:['openFile'],filters:[{name:'Звук · до 8 секунд',extensions:['wav','mp3','aiff','aif','m4a']}]});
      if(result.canceled || !result.filePaths?.[0])return {status:'cancelled'};
      const sound=await importSound(result.filePaths[0],directory);
      return {...await controller.addSound(sound),selected:sound.id};
    }finally{choosing=false;}
  });
  app.once('will-quit',()=>{controller.close();audio.close();for(const notification of notifications)notification.close();notifications.clear();});
  return controller;
}
module.exports={register};
