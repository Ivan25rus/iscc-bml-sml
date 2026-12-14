function managementFreshness(state,receivedAt,now=Date.now()) {
  const ageView=view=>{
    if(!view)return view;
    if(view.connected===false)return {...view,connectionState:view.connectionState==='stale'?'stale':'unavailable',evidenceReady:false,openingStates:{},receipts:{}};
    if(!Number.isFinite(view.checkedAt) && !Number.isFinite(view.snapshotAgeMs))
      return view.connected===null || view.connectionState==='checking'
        ? {...view,connected:null,connectionState:'checking',evidenceReady:false,openingStates:{},receipts:{}} : view;
    const age=Number.isFinite(view.checkedAt) ? now-view.checkedAt : view.snapshotAgeMs+Math.max(0,now-receivedAt);
    const fresh=age>=-250 && age<=2500;
    const checking=view.connectionState==='checking' || view.connected===null;
    return {...view,snapshotAgeMs:Math.max(0,age),connected:checking ? null : view.connected===true && fresh,
      ...(checking ? {connectionState:'checking',evidenceReady:false,openingStates:{},receipts:{}} :
        fresh ? {} : {connectionState:'stale',evidenceReady:false,
          reason:'Состояние счёта уточняется',openingStates:{},receipts:{}})};
  };
  const states=state.accountStates && Object.fromEntries(Object.entries(state.accountStates).map(([id,view])=>[id,ageView(view)]));
  const primary=ageView(state);
  if(!states)return primary;
  const own=states[String(state.account)];
  return {...primary,accountStates:states,...(own ? {connected:own.connected,snapshotAgeMs:own.snapshotAgeMs} : {})};
}
module.exports={managementFreshness};
