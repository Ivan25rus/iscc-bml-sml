const https=require('https');
const {performance}=require('perf_hooks');
const {resolveSecureConfig,tlsOptions,connectionURL}=require('./secureAuth');
const {followers}=require('./sizing');

// A single diagnostic GET with a longer deadline. This never changes the
// adapter's trading/read deadlines, quote freshness or saved configuration.
async function managementTransferProbe(config) {
  const cfg=resolveSecureConfig(config),url=connectionURL(cfg);url.pathname='/management';
  const report={startedAt:new Date().toISOString(),readOnly:true,tradeRequestsSent:0,timeoutMs:15000,chunks:[]};
  const start=performance.now(),elapsed=()=>Number((performance.now()-start).toFixed(3));
  let request,timer;
  try {
    const state=await new Promise((resolve,reject)=>{
      request=https.request(url,{method:'GET',...tlsOptions(cfg),agent:false,headers:{authorization:`Bearer ${cfg.token}`}},response=>{
        report.headersMs=elapsed();report.httpStatus=response.statusCode;
        let bytes=0,body='';
        response.on('data',chunk=>{
          bytes+=chunk.length;report.receivedBytes=bytes;
          if(report.chunks.length<1000)report.chunks.push({atMs:elapsed(),bytes:chunk.length});
          if(bytes>1024*1024){request.destroy(Error('Diagnostic response exceeds 1 MiB'));return;}
          body+=chunk;
        });
        response.on('error',reject);
        response.on('end',()=>{
          report.totalMs=elapsed();
          try {
            const value=JSON.parse(body);
            if(response.statusCode!==200)throw Error('Diagnostic HTTP '+response.statusCode);
            if(String(value.account)!==String(cfg.account) || value.server!==cfg.server)throw Error('Diagnostic account/server mismatch');
            for(const account of [String(cfg.account),...followers(cfg).filter(row=>row.enabled).map(row=>row.account)]){
              const row=value.accountStates?.[account];
              if(!row?.connected || String(row.account)!==account || row.server!==cfg.server)throw Error('Both diagnostic account identities/connectivity not confirmed');
            }
            resolve(value);
          } catch(error){reject(error);}
        });
      });
      request.on('socket',socket=>{
        socket.once('connect',()=>{report.tcpMs=elapsed();});
        socket.once('secureConnect',()=>{report.tlsMs=elapsed();});
      });
      request.on('error',reject);
      timer=setTimeout(()=>request.destroy(Error('Diagnostic read timed out')),15000);
      request.end();
    });
    const size=value=>Buffer.byteLength(JSON.stringify(value));
    report.jsonBytes=size(state);
    report.estimatedCompactGzipBytes=require('zlib').gzipSync(Buffer.from(JSON.stringify(state)),{level:1}).length;
    report.rootBytes=Object.fromEntries(Object.entries(state).map(([key,value])=>[key,size(value)]));
    report.accounts=Object.fromEntries(Object.entries(state.accountStates).map(([account,value])=>[account,{
      connected:value.connected,fields:Object.fromEntries(Object.entries(value).map(([key,item])=>[key,{bytes:size(item),...(Array.isArray(item)?{rows:item.length,states:item.reduce((counts,row)=>{counts[row.state || 'none']=(counts[row.state || 'none'] || 0)+1;return counts;},{})}:{})}]))
    }]));
  } catch(error){report.error=error.message;report.totalMs=elapsed();}
  finally {clearTimeout(timer);request?.destroy();}
  report.finishedAt=new Date().toISOString();
  return report;
}
module.exports={managementTransferProbe};
