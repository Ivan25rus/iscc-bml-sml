const {performance}=require('perf_hooks');
const {MT5VPSAdapter}=require('./client');
const {distribution}=require('./transportMeasure');
const {followers}=require('./sizing');

async function quotePauseProbe(config,seconds=30,mode='idle',{readTimeoutMs=2500}={}) {
  if (!Number.isInteger(seconds) || seconds<5 || seconds>120 || !['idle','checks'].includes(mode)) throw Error('Probe requires 5–120 seconds and idle/checks');
  const report={startedAt:new Date().toISOString(),seconds,mode,readOnly:true,tradeRequestsSent:0,events:[],reads:[]};
  const primary=new MT5VPSAdapter(config),connections=[primary];
  const samples=[],prices={};
  primary.on('quote:updated',({symbol,quote,at})=>{
    const observed=prices[symbol] ||= {distinct:new Set(),gaps:[],lastAt:null,count:0};
    observed.distinct.add(quote.bid+':'+quote.ask);
    if (observed.lastAt!==null) observed.gaps.push(at-observed.lastAt);
    observed.lastAt=at;
    observed.count++;
  });
  primary.on('quote:timing',row=>samples.push(row));
  primary.on('quote:stream-status',row=>{if(report.events.length<300)report.events.push(row);});
  const read=async(connection,route)=>{
    if (!['/health','/management','/diagnostics'].includes(route)) throw Error('Read-only route required');
    const startedAt=Date.now(),start=performance.now();
    const record={account:String(connection.config.account),route,startedAt};report.reads.push(record);
    try {
      const value=await connection.request(route,undefined,{readTimeoutMs});
      record.completedAt=Date.now();record.elapsedMs=performance.now()-start;
      if(route==='/management') {
        const expected=[String(config.account),...followers(config).filter(row=>row.enabled).map(row=>row.account)];
        if(expected.some(account=>!value.accountStates?.[account]?.connected || String(value.accountStates[account].account)!==account || value.accountStates[account].server!==config.server))throw Error('Both account identities/connectivity not confirmed');
      }
      return value;
    } catch(error){record.completedAt=Date.now();record.elapsedMs=performance.now()-start;record.error=error.message;throw error;}
  };
  try {
    report.before=await read(primary,'/diagnostics');
    await read(primary,'/management');
    for(const row of followers(config).filter(row=>row.enabled))connections.push(new MT5VPSAdapter({...config,account:row.account,routePrefix:'/accounts/'+row.account,mirrorAccount:null,followers:[]}));
    primary.ensureQuoteStream();
    const until=performance.now()+seconds*1000;
    let iteration=0;
    while(performance.now()<until) {
      if(mode==='checks') {
        try {if(iteration++%2===0)await Promise.all(connections.map(connection=>read(connection,'/health')));else await read(primary,'/management');}
        catch { /* Keep observing and preserve every failed read. Never retry a trade. */ }
      }
      await new Promise(resolve=>setTimeout(resolve,Math.min(1000,Math.max(1,until-performance.now()))));
    }
    report.after=await read(primary,'/diagnostics');
  } catch(error){report.error=error.message;}
  finally {connections.forEach(connection=>connection.close());}
  report.finishedAt=new Date().toISOString();
  report.continuity=primary.quoteContinuity.summary();
  report.streamDiagnostics={...primary.streamDiagnostics};
  report.captureGapMs=distribution(samples.slice(1).map(row=>row.captureGapMs));
  report.arrivalGapMs=distribution(samples.slice(1).map(row=>row.arrivalGapMs));
  report.frameAgeMs=distribution(samples.map(row=>row.frameAgeMs));
  report.gaps=samples.filter(row=>row.arrivalGapMs>=750 || row.captureGapMs>=750).slice(0,100);
  report.instruments=Object.fromEntries(Object.entries(prices).map(([symbol,value])=>[symbol,{
    distinctPrices:value.distinct.size,changingPricesObserved:value.distinct.size>1,
    snapshots:value.count,arrivalGapMs:distribution(value.gaps)
  }]));
  if(!report.error && ![config.spxSymbol,config.ustecSymbol].every(symbol=>prices[symbol]))report.error='Both instrument streams not observed';
  report.limitation='GET and frame timing only; not broker order execution. Read overlap alone does not prove causation; capture gaps, arrival gaps and local event-loop delays distinguish observed layers.';
  return report;
}
module.exports={quotePauseProbe};
