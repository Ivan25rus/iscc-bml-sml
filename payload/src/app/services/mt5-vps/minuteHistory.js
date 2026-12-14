// On-demand chart reads only. Existing UI refreshes drive bounded retries.
function createMinuteHistory({load,changed=()=>{},now=Date.now}) {
  const rows=new Map();let closed=false;
  function get(symbol,{basis='bid',enabled=true,force=false}={}) {
    if(!enabled)return {data:null,loading:false,error:basis==='ask'?'Минутные бары Ask требуют обновления приёмника MT5':'Минутные бары недоступны на этом приёмнике'};
    if(!symbol || closed)return {data:null,loading:false,error:''};
    const key=`${symbol}:${basis}`;
    let row=rows.get(key);
    if(!row){row={data:null,minute:-1,attemptMinute:-1,attempts:0,lastAttempt:-Infinity,retryAt:0,error:'',pending:null};rows.set(key,row);}
    const time=now(),minute=Math.floor(time/60000);
    if(row.attemptMinute!==minute){row.attemptMinute=minute;row.attempts=0;row.retryAt=0;}
    if(!row.pending && (force || row.minute!==minute) && time-row.lastAttempt>=1000
      && (force || row.attempts<3 && time>=row.retryAt)) {
      row.attempts++;row.lastAttempt=time;row.error='';
      row.pending=Promise.resolve().then(()=>load(symbol,basis)).then(reply=>{
        if(reply?.status!=='ok' || !reply.data || !Array.isArray(reply.data.bars) || !reply.data.bars.length)
          throw Error(reply?.reason || 'MT5 пока не вернул минутные бары');
        row.data=reply.data;row.minute=minute;
      }).catch(error=>{row.error=error.message;row.retryAt=now()+2000;})
        .finally(()=>{row.pending=null;if(!closed)changed();});
    }
    return {data:row.data,loading:!!row.pending,error:row.error};
  }
  return {get,retry:(symbol,basis)=>get(symbol,{basis,force:true}),close(){closed=true;}};
}
module.exports={createMinuteHistory};
