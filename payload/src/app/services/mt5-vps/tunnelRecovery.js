const fs=require('fs');
const path=require('path');
const {execFile}=require('child_process');
const LABEL='local.iscc.securetunnel';
function expectedConfig(directory,direct=false,fdpass=false,host) {
  if(fdpass && !direct)throw Error('Socket handoff requires dedicated physical transport');
  const lines=['Host iscc-transport',`  HostName ${host}`,'  User iscc_tunnel','  Port 443',
    '  AddressFamily inet','  BatchMode yes','  IdentitiesOnly yes','  IdentityAgent none',
    `  IdentityFile "${directory}/mac_ed25519"`,`  UserKnownHostsFile "${directory}/known_hosts"`,
    '  GlobalKnownHostsFile /dev/null','  StrictHostKeyChecking yes','  UpdateHostKeys no',
    '  HostKeyAlgorithms ssh-ed25519','  PasswordAuthentication no','  KbdInteractiveAuthentication no',
    '  ForwardAgent no','  ForwardX11 no','  RequestTTY no','  ExitOnForwardFailure yes',
    '  LocalForward 127.0.0.1:9443 127.0.0.1:9443','  ConnectTimeout 6','  ConnectionAttempts 1',
    '  ServerAliveInterval 5','  ServerAliveCountMax 2','  TCPKeepAlive yes'];
  if (direct) {
    lines.push(`  ProxyCommand /usr/bin/python3 -B "${directory}/${fdpass ? 'fdpass_proxy.py' : 'direct_proxy.py'}"`);
    if(fdpass)lines.push('  ProxyUseFdpass yes');
  }
  return [...lines,''].join('\n');
}
function parseAgentPlist(file) {
  return new Promise((resolve,reject)=>execFile('/usr/bin/plutil',['-convert','json','-o','-',file],
    {encoding:'utf8',timeout:3000,maxBuffer:65536},(error,text)=>{
      if(error)return reject(error);
      try {resolve(JSON.parse(text));} catch(error) {reject(error);}
    }));
}
function createTunnelRecovery(userDirectory,{home=require('os').homedir(),uid=process.getuid?.(),
  parsePlist=parseAgentPlist,
  restart=(label=LABEL)=>new Promise((resolve,reject)=>execFile('/bin/launchctl',['kickstart','-k',`gui/${uid}/${label}`],{timeout:5000},error=>error ? reject(Error('Не удалось перезапустить соединение с VPS')) : resolve()))}={}) {
  const directory=path.join(userDirectory,'secure-tunnel'),plist=path.join(home,'Library/LaunchAgents',LABEL+'.plist');
  async function available(config,route='primary') {
    if(!['primary','quotes','reads'].includes(route))return false;
    if (config.connectAddress!=='127.0.0.1') return false;
    try {
      const files=[directory,path.join(directory,'installed.json'),path.join(directory,'ssh_config'),path.join(directory,'known_hosts'),path.join(directory,'mac_ed25519'),plist];
      const stats=await Promise.all(files.map(file=>fs.promises.lstat(file)));
      for (const stat of stats) {
        if (stat.isSymbolicLink() || stat.uid!==uid || stat.mode & 0o077) return false;
      }
      const [marker,sshConfig,knownHosts]=await Promise.all(['installed.json','ssh_config','known_hosts'].map(name=>fs.promises.readFile(path.join(directory,name),'utf8')));
      const installed=JSON.parse(marker);
      if (!installed.activated || installed.userId!==uid || installed.label!==LABEL) return false;
      const direct=installed.directTransport===true,fdpass=installed.fdpassTransport===true;
      const profile=config.tunnelRecovery;
      const host=profile?.host;
      if(typeof host!=='string' || !/^[a-zA-Z0-9][a-zA-Z0-9.-]{0,252}$/.test(host)
        || sshConfig!==expectedConfig(directory,direct,fdpass,host))return false;
      const knownHostPrefix='['+host+']:443 ssh-ed25519 ';
      if (!knownHosts.startsWith(knownHostPrefix) || !/^[A-Za-z0-9+/]{68}\n$/.test(knownHosts.slice(knownHostPrefix.length))) return false;
      if (direct) {
        const proxy=path.join(directory,'direct_proxy.py'),stat=await fs.promises.lstat(proxy);
        if (stat.isSymbolicLink() || stat.uid!==uid || stat.mode & 0o077 || require('crypto').createHash('sha256').update(await fs.promises.readFile(proxy)).digest('hex')!==profile.direct) return false;
        files.push(proxy);stats.push(stat);
      }
      if(fdpass) {
        const proxy=path.join(directory,'fdpass_proxy.py'),stat=await fs.promises.lstat(proxy);
        if(stat.isSymbolicLink() || stat.uid!==uid || stat.mode & 0o077 || require('crypto').createHash('sha256').update(await fs.promises.readFile(proxy)).digest('hex')!==profile.fdpass)return false;
        files.push(proxy);stats.push(stat);
      }
      if(route!=='primary') {
        const file=path.join(directory,route+'_config');
        const agent=path.join(home,'Library/LaunchAgents','local.iscc.'+route+'.plist');
        for(const extra of [file,agent]){
          const stat=await fs.promises.lstat(extra);
          if(!stat.isFile() || stat.uid!==uid || stat.mode & 0o077)return false;
          files.push(extra);stats.push(stat);
        }
        const expected=sshConfig.replace('127.0.0.1:9443',route==='quotes'?'127.0.0.1:19446':'127.0.0.1:19447')
          +'  ControlMaster no\n  ControlPath none\n';
        if(await fs.promises.readFile(file,'utf8')!==expected)return false;
        const aux=await parsePlist(agent);
        if(aux.Label!=='local.iscc.'+route || aux.KeepAlive!==true || aux.RunAtLoad!==true ||
           JSON.stringify(aux.ProgramArguments)!==JSON.stringify(['/usr/bin/ssh','-N','-T','-F',file,'iscc-transport']))return false;
      }
      const spec=await parsePlist(plist);
      // No authorization cache: reject changes made while the helper was
      // running. The private key is checked by metadata only, never read.
      const after=await Promise.all(files.map(file=>fs.promises.lstat(file)));
      if(after.some((stat,i)=>stat.isSymbolicLink() || ['dev','ino','mode','uid','size','mtimeMs','ctimeMs'].some(key=>stat[key]!==stats[i][key])))return false;
      return spec.Label===LABEL && spec.RunAtLoad===true && spec.KeepAlive===true
        && JSON.stringify(spec.ProgramArguments)===JSON.stringify(['/usr/bin/ssh','-N','-T','-F',path.join(directory,'ssh_config'),'iscc-transport']);
    } catch {return false;}
  }
  const pending=new Map();
  return {available,reconnect(config,route='primary',canRestart=()=>true) {
    if (!pending.has(route)) pending.set(route,(async()=>{
      if (!await available(config,route)) throw Error('Защищённый туннель не настроен или его настройки изменились');
      if(!canRestart())throw Error('Перезапуск отложен');
      await restart(route==='primary'?LABEL:'local.iscc.'+route);
    })().finally(()=>pending.delete(route)));
    return pending.get(route);
  }};
}
// Only transport failures count. A pending account view or business rejection
// must never cause a tunnel reset. Recheck all guards after async validation.
function monitorRoutes(connection,recovery,busy,clock=Date.now) {
  const states=new Map();
  return async(route,ok)=>{
    if(connection.closed || !['primary','quotes','reads'].includes(route))return;
    const now=clock();
    const state=states.get(route) || {failures:0,after:0};
    states.set(route,state);
    if(ok){state.failures=0;return;}
    if(route==='reads')connection.readFallbackUntil=now+10000;
    if(!state.failures || now-state.first>60000){state.first=now;state.failures=0;}
    state.failures++;
    const allowed=()=>!connection.closed && state.failures>=2 &&
      (route!=='primary' || (!connection.pendingWrites && !connection.connectionRestarting &&
        !connection.primaryResetting && !busy()));
    if(now<state.after || now-state.first<3000 || !allowed())return;
    state.after=now+60000;
    let locked=false;
    try {
      await recovery.reconnect(connection.config,route,()=>{
        if(!allowed())return false;
        if(route==='primary'){locked=true;connection.primaryResetting=true;}
        return true;
      });
      state.failures=0;
      connection.recordQuoteStream('tunnel','restarted',{route});
    } catch {connection.recordQuoteStream('tunnel','restart-skipped',{route});}
    finally {if(locked)connection.primaryResetting=false;}
  };
}
module.exports={createTunnelRecovery,expectedConfig,monitorRoutes};
