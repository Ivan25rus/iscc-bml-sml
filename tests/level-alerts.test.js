const test=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs/promises');
const os=require('node:os');
const path=require('node:path');
const vm=require('node:vm');
const {EventEmitter}=require('node:events');
const {createController,defaults,normalizeConfig}=require('../payload/src/app/services/levelAlerts/controller');
const {createAudio,importSound}=require('../payload/src/app/services/levelAlerts/audio');
const {createApproachPreparation}=require('../payload/src/app/services/mt5-vps/approachPreparation');
const flush=()=>new Promise(resolve=>setImmediate(resolve));
function fixture(saved=null,clock=Date.now) {
  const scheduled=[],played=[],cancelled=[],shown=[],writes=[],current={};let reads=0;
  const controller=createController({read:async()=>{reads++;return saved;},write:async value=>writes.push(value),getCurrent:symbol=>current[symbol],
    play:(...args)=>{played.push(args);return Promise.resolve();},cancel:key=>cancelled.push(key),show:value=>shown.push(value),schedule:fn=>scheduled.push(fn),clock});
  return {controller,scheduled,played,cancelled,shown,writes,current,get reads(){return reads;},run(){while(scheduled.length)scheduled.shift()();}};
}
function nearby(ticker='USTEC',level=100){return {ticker,key:ticker,level,near:true,threshold:12};}
test('A level approach alerts and updates the card without raising the ISCC window',async()=>{
  const source=await fs.readFile(require.resolve('../reference/level-alerts.js.txt'),'utf8');
  const start=source.indexOf('    onApproach:value => {');
  const handler=source.slice(start,source.indexOf('\n  });',start));
  const alerts=[],messages=[],value=nearby();
  const context={levelAlerts:{approach:row=>alerts.push(row)},mainWindow:{isDestroyed:()=>false,
    webContents:{send:(...args)=>messages.push(args)}}};
  const onApproach=vm.runInNewContext(`({${handler}}).onApproach`,context);
  onApproach(value);
  assert.deepEqual(alerts,[value]);
  assert.deepEqual(messages,[['mt5-vps:approach',value]]);
  context.mainWindow.isDestroyed=()=>true;
  onApproach(value);
  assert.deepEqual(alerts,[value,value]);
  assert.equal(messages.length,1);
});
test('Alert preferences fail closed until read, persist disabled instruments, and enabling inside a fresh zone alerts once',async()=>{
  const saved=defaults();saved.instruments.USTEC.enabled=false;const f=fixture(saved);f.current.USTEC=nearby();
  f.controller.approach(f.current.USTEC);f.run();assert.equal(f.played.length,0);
  await f.controller.ready;f.run();assert.equal(f.played.length,0);
  await f.controller.update('USTEC',{enabled:true});f.run();assert.equal(f.played.length,1);assert.equal(f.writes[0].instruments.USTEC.enabled,true);
  assert.equal(f.writes[0].instruments.SPX500.enabled,true);assert.equal(f.reads,1);
  f.controller.close();
});
test('Existing approach latch gives exact x2 alerts above and below, rearms outside x2.25, and adds no warm requests',async()=>{
  let now=10000,warms=0;const f=fixture(null,()=>now);await f.controller.ready;
  const preparation=createApproachPreparation({clock:()=>now,getGroups:()=>[
    {key:'nq',ticker:'USTEC',levels:[100],maxOffset:6},{key:'sp',ticker:'SPX500',levels:[500],maxOffset:3}],
    warm:async()=>{warms++;},onState:value=>{f.current[value.ticker]=value;},onApproach:f.controller.approach});
  const quote=(symbol,price,age=0)=>preparation.update({provider:'mt5-vps',symbol,quote:{bid:price-.1,ask:price+.1},quoteUpdatedAt:now-age});
  quote('USTEC',112.01);f.run();assert.equal(f.played.length,0);
  quote('USTEC',112);f.run();assert.equal(f.played.length,1);
  for(let i=0;i<200;i++){quote('USTEC',110);preparation.tick();}f.run();assert.equal(f.played.length,1);
  quote('USTEC',112.1);quote('USTEC',111.9);f.run();assert.equal(f.played.length,1);
  quote('SPX500',494);f.run();assert.equal(f.played.length,2);assert.equal(f.played[1][2],'SPX500');
  quote('USTEC',114,751);quote('USTEC',110);f.run();assert.equal(f.played.length,2);
  quote('USTEC',114);now+=5000;quote('USTEC',88);f.run();assert.equal(f.played.length,3);
  await flush();assert.equal(warms,1);assert.equal(f.reads,1);
  preparation.close();f.controller.close();
});
test('Rapid re-entries cannot flood banners or sounds and the limit is independent per instrument',async()=>{
  let now=10000;const f=fixture(null,()=>now);await f.controller.ready;
  f.current.USTEC=nearby();f.current.SPX500=nearby('SPX500',500);
  f.controller.approach(f.current.USTEC);f.run();
  for(let i=0;i<100;i++){f.controller.approach(f.current.USTEC);f.run();}
  f.controller.approach(f.current.SPX500);f.run();assert.equal(f.played.length,2);
  now+=4999;f.controller.approach(f.current.USTEC);f.run();assert.equal(f.played.length,2);
  now++;f.controller.approach(f.current.USTEC);f.run();assert.equal(f.played.length,3);f.controller.close();
});
test('Unchecking cancels a scheduled signal and active audio without affecting the other instrument',async()=>{
  const f=fixture();await f.controller.ready;f.current.USTEC=nearby();f.current.SPX500=nearby('SPX500',500);
  f.controller.approach(f.current.USTEC);f.controller.approach(f.current.SPX500);
  await f.controller.update('USTEC',{enabled:false});f.run();
  assert.deepEqual(f.played.map(args=>args[2]),['SPX500']);assert.deepEqual(f.cancelled,['USTEC']);f.controller.close();
});
test('Stale or changed level at deferred playback suppresses a signal; zero volume keeps the banner',async()=>{
  const f=fixture();await f.controller.ready;f.current.USTEC=nearby();f.controller.approach(f.current.USTEC);
  f.current.USTEC={near:false};f.run();assert.equal(f.played.length,0);
  f.current.USTEC=nearby();f.controller.approach(f.current.USTEC);f.current.USTEC=nearby('USTEC',200);f.run();assert.equal(f.shown.length,0);
  await f.controller.update('USTEC',{volume:0});f.controller.approach(f.current.USTEC);f.run();assert.equal(f.shown.length,1);assert.equal(f.played.length,0);f.controller.close();
});
test('Banner failure cannot suppress sound and an unresolved sound does not block the other account symbol',async()=>{
  const played=[],current={USTEC:nearby(),SPX500:nearby('SPX500',500)};
  const c=createController({read:async()=>null,write:async()=>{},getCurrent:s=>current[s],play:(...a)=>{played.push(a);return new Promise(()=>{});},cancel:()=>{},show:()=>{throw Error('OS banner denied');}});
  await c.ready;await flush();assert.deepEqual(played.map(a=>a[2]),['USTEC','SPX500']);c.close();
});
test('Preview uses selected sound and volume even when alerts are disabled and never changes saved preferences',async()=>{
  const f=fixture();await f.controller.ready;await f.controller.update('USTEC',{enabled:false});const before=JSON.stringify((await f.controller.get()).config);
  await f.controller.preview('Pop',25);assert.deepEqual(f.played[0].slice(0,3),['Pop',25,'preview']);
  assert.equal(JSON.stringify((await f.controller.get()).config),before);
  assert.equal((await f.controller.preview('Ping',0)).silent,true);assert.equal(f.played.length,1);f.controller.close();
});
test('Unavailable LT state and failed diagnostic logging cannot throw into the quote loop',async()=>{
  const scheduled=[];
  const c=createController({read:async()=>null,write:async()=>{},getCurrent:()=>{throw Error('LT unavailable');},
    play:()=>{throw Error('should not play');},cancel:()=>{},show:()=>{throw Error('should not show');},log:()=>{throw Error('log unavailable');},schedule:fn=>scheduled.push(fn)});
  await c.ready;c.approach(nearby());assert.doesNotThrow(()=>scheduled.shift()());assert.equal((await c.get()).error,null);c.close();
});
test('Invalid saved config stays silent; malformed patches and paths are rejected',async()=>{
  const f=fixture({version:99});f.current.USTEC=nearby();await f.controller.ready;f.run();assert.equal(f.played.length,0);assert.match((await f.controller.get()).error,/выключены/);
  for(const patch of [{enabled:'false'},{volume:101},{volume:-1},{sound:'../../bad'},{unknown:true}])await assert.rejects(f.controller.update('USTEC',patch));
  await assert.rejects(f.controller.update('OTHER',{enabled:true}));f.controller.close();
});
test('Preference writes preserve ordering while quote approach handling never waits on disk',async()=>{
  let release;const writes=[],f=fixture();await f.controller.ready;
  const c=createController({read:async()=>null,getCurrent:()=>null,play:()=>{},cancel:()=>{},show:()=>{},write:value=>{writes.push(value);return writes.length===1?new Promise(resolve=>release=resolve):Promise.resolve();}});
  await c.ready;const first=c.update('USTEC',{volume:20});await flush();const second=c.update('SPX500',{enabled:false});await flush();
  assert.equal(writes.length,1);assert.equal((await c.get()).config.instruments.SPX500.enabled,false);
  release();await Promise.all([first,second]);assert.equal(writes.length,2);assert.equal(writes[1].instruments.USTEC.volume,20);assert.equal(writes[1].instruments.SPX500.enabled,false);c.close();f.controller.close();
});
test('Audio starts no process while idle or muted, uses explicit afplay arguments and one active process',async()=>{
  const children=[],calls=[];const audio=createAudio({directory:'/tmp/sounds',start:(...args)=>{
    const child=new EventEmitter();child.kill=()=>{child.killed=true;};children.push(child);calls.push(args);return child;}});
  assert.equal(calls.length,0);await audio.play('Glass',0,'USTEC');assert.equal(calls.length,0);
  const first=audio.play('Glass',40,'USTEC'),second=audio.play('Ping',25,'SPX500');assert.equal(calls.length,1);
  assert.deepEqual(calls[0].slice(0,2),['/usr/bin/afplay',['-v','0.4','/System/Library/Sounds/Glass.aiff']]);
  children[0].emit('exit',0);await first;assert.equal(calls.length,2);audio.cancel('SPX500');await second;assert.equal(children[1].killed,true);audio.close();
});
test('Audio errors, bounded pending queue and shutdown leave no owned player',async()=>{
  const children=[];const audio=createAudio({directory:'/tmp/sounds',start:()=>{const c=new EventEmitter();c.kill=()=>{c.killed=true;};children.push(c);return c;}});
  const one=audio.play('Pop',20,'one'),two=audio.play('Pop',20,'two'),three=audio.play('Pop',20,'three'),four=audio.play('Pop',20,'four');
  await two;assert.equal(children.length,1);audio.close();await Promise.all([one,three,four]);assert.equal(children[0].killed,true);
  const failed=createAudio({directory:'/tmp/sounds',start:()=>{throw Error('missing');}});await assert.rejects(failed.play('Ping',40,'preview'));failed.close();
  await assert.doesNotReject(audio.play('../../bad',10,'bad')); // Closed players ignore further playback.
  const invalid=createAudio({directory:'/tmp/sounds'});await assert.rejects(invalid.play('../../bad',10,'bad'));invalid.close();
});
test('Custom sound import validates duration and size, copies locally and records a safe content identity',async t=>{
  const root=await fs.mkdtemp(path.join(os.tmpdir(),'iscc-alert-test-'));t.after(()=>fs.rm(root,{recursive:true,force:true}));
  const input=path.join(root,'мой звук.wav'),directory=path.join(root,'sounds');await fs.writeFile(input,'audio');
  const sound=await importSound(input,directory,{probe:async()=>'estimated duration: 0.7 sec'});
  assert.match(sound.id,/^custom-[a-f0-9]{64}$/);assert.match(sound.file,/^[a-f0-9]{64}\.wav$/);assert.equal(await fs.readFile(path.join(directory,sound.file),'utf8'),'audio');
  const config=defaults();config.customSounds=[sound];config.instruments.USTEC.sound=sound.id;assert.equal(normalizeConfig(config).instruments.USTEC.sound,sound.id);
  await assert.rejects(importSound(input,directory,{probe:async()=>'estimated duration: 20 sec'}),/до 8/);
  await assert.rejects(importSound(input,directory,{probe:async()=>'not audio'}),/до 8/);
  await assert.rejects(importSound(path.join(root,'bad.txt'),directory),/Выбери/);
  const big=path.join(root,'big.wav');await fs.writeFile(big,Buffer.alloc(8*1024*1024+1));await assert.rejects(importSound(big,directory),/8 МБ/);
});
