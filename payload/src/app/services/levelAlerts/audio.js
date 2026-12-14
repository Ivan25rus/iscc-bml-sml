const {spawn,execFile}=require('child_process');
const fs=require('fs').promises;
const path=require('path');
const crypto=require('crypto');
const {BUILTINS}=require('./controller');
function createAudio({directory,start=spawn,setTimer=setTimeout,clearTimer=clearTimeout}={}) {
  let active=null,closed=false;const queue=[];
  function finish(item,error) {
    if(item.done)return;item.done=true;clearTimer(item.timer);
    if(active===item)active=null;
    error ? item.reject(error) : item.resolve();
    pump();
  }
  function pump() {
    if(active || closed)return;
    const item=queue.shift();if(!item)return;active=item;
    try {
      const child=start('/usr/bin/afplay',['-v',String(item.volume/100),item.file],{stdio:'ignore',windowsHide:true});
      item.child=child;
      child.once('error',()=>finish(item,Error('Звук недоступен')));
      child.once('exit',code=>finish(item,code && !item.cancelled ? Error('Не удалось проиграть звук') : null));
      item.timer=setTimer(()=>{child.kill();finish(item,Error('Звук остановлен по времени'));},10000);item.timer.unref?.();
    }catch {finish(item,Error('Не удалось запустить звук'));}
  }
  function cancel(key) {
    for(let i=queue.length-1;i>=0;i--)if(!key || queue[i].key===key){const item=queue.splice(i,1)[0];item.done=true;item.resolve();}
    if(active && (!key || active.key===key)){
      const item=active;item.cancelled=true;item.child?.kill();finish(item);
    }
  }
  return {
    play(id,volume,key,customSounds=[]) {
      if(closed)return Promise.resolve();
      const builtin=BUILTINS.find(row=>row.id===id),custom=customSounds.find(row=>row.id===id);
      const file=builtin ? path.join('/System/Library/Sounds',id+'.aiff') : custom && /^[a-f0-9]{64}\.(wav|mp3|aiff|m4a)$/.test(custom.file) ? path.join(directory,custom.file) : null;
      if(!file || !Number.isInteger(volume) || volume<0 || volume>100)return Promise.reject(Error('Некорректный звук'));
      if(volume===0)return Promise.resolve();
      // At most one player and two pending short signals; never block IPC.
      return new Promise((resolve,reject)=>{
        const same=queue.findIndex(item=>item.key===key);
        if(same>=0)queue.splice(same,1)[0].resolve();
        if(queue.length>=2)queue.shift().resolve();
        queue.push({file,volume,key,resolve,reject});pump();
      });
    },cancel,
    close(){closed=true;cancel();}
  };
}
async function importSound(file,directory,{probe=(file)=>new Promise((resolve,reject)=>execFile('/usr/bin/afinfo',[file],{timeout:5000,maxBuffer:65536},(error,text)=>error?reject(error):resolve(text)))}={}) {
  const extension=path.extname(file).slice(1).toLowerCase().replace(/^aif$/,'aiff');
  if(!['wav','mp3','aiff','m4a'].includes(extension))throw Error('Выбери WAV, MP3, AIFF или M4A');
  const stat=await fs.stat(file);
  if(!stat.isFile() || stat.size>8*1024*1024)throw Error('Размер звука — не больше 8 МБ');
  const text=await probe(file),seconds=Number(/estimated duration:\s*([\d.]+)\s*sec/i.exec(text)?.[1]);
  if(!Number.isFinite(seconds) || seconds<=0 || seconds>8)throw Error('Выбери короткий звук длительностью до 8 секунд');
  const data=await fs.readFile(file);if(data.length>8*1024*1024)throw Error('Размер звука — не больше 8 МБ');
  const hash=crypto.createHash('sha256').update(data).digest('hex'),name=hash+'.'+extension;
  await fs.mkdir(directory,{recursive:true,mode:0o700});
  await fs.writeFile(path.join(directory,name),data,{mode:0o600});
  return {id:'custom-'+hash,file:name,name:path.basename(file).slice(0,120)};
}
module.exports={createAudio,importSound};
