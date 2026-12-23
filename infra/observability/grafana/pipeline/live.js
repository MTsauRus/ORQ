const dbCounters=new Map();
let lastLiveStatus='';
function applyGrafanaChecks(raw,checks,rules){
 const coverage=new Map();
 for(const {metric,value} of checks){
   const key=metric.view_check;
   if(!Object.hasOwn(rules,key)||!key.endsWith('.coverage'))continue;
   const level=Number(value[1]);
   if(Number.isFinite(level))coverage.set(key,level);
 }
 for(const {metric,value} of checks){
   const key=metric.view_check;
   if(!Object.hasOwn(rules,key))continue;
   const [host,id]=key.split('|'),stage=id.split('.')[0],a=(raw[host]??={}),v=Number(value[1]);
   const captured=coverage.get(host+'|'+stage+'.coverage');
   if(captured===undefined||!finite(v))continue;
   const [,warn,crit,dir,strict]=rules[key];
   const exceeds=t=>t!==null&&(dir==='up'?(strict?v>t:v>=t):(strict?v<t:v<=t));
   const level=exceeds(crit)?2:exceeds(warn)?1:0;
   a.levels??={};a.alerts??={};a.levels[stage]=Math.max(a.levels[stage]??0,captured,level);
   if(level>0&&level>=(a.alerts[id]?.[0]??0))a.alerts[id]=[level,v];
 }
}
async function readLive(base,signal){const at=Date.now()/1000,raw=Object.create(null);
 async function query(expr){
  const res=await fetch(base+'/api/v1/query',{method:'POST',headers:{'Content-Type':'application/x-www-form-urlencoded'},body:new URLSearchParams({query:expr,time:String(at)}),signal});
  if(!res.ok)throw Error('HTTP '+res.status);const json=await res.json();if(json.status!=='success'||!Array.isArray(json.data?.result))throw Error('Prometheus 응답 오류');return json.data.result;
 }
 const up=await query('max by(host,job,role)(up and (timestamp(up) > time()-45))');
 const rules=Object.create(null);
 for(const row of up){
  const {host,job}=row.metric,role=roleJob[job];if(!role||typeof host!=='string'||host.includes('|'))continue;
  const stages=roleStage[role];
  for(const [key,rule] of Object.entries(data.livechecks)){
   const [orig,id]=key.split('|'),target=host+'|'+id;if(!stages.includes(id.split('.')[0])||rules[target])continue;
   rules[target]=[rule[0].split('host="'+orig+'"').join('host='+JSON.stringify(host)),...rule.slice(1)];
  }
 }
 // One instant query per frame. Preserve gauge/counter timestamps when evaluating freshness.
 const expr=Object.entries(data.queries).map(([key,q])=>{
   const expr=(q.includes('rate(')||q.includes('increase('))?q:q.replace(/([A-Za-z_:][A-Za-z0-9_:]*\{[^}]*\})/,m=>'('+m+' and (timestamp('+m+') > '+Math.floor(at-30)+'))');
   return 'label_replace(('+expr+'),"view_key","'+key+'","","")'}).concat(Object.entries(rules).map(([key,[q]])=>'label_replace(('+q+'),"view_check",'+JSON.stringify(key)+',"","")')).join(' or ');
 const results=await query(expr);
 const checks=[];for(const row of results){if(row.metric.view_check){checks.push(row);continue}const l=row.metric,k=l.view_key,n=l.host,v=Number(row.value[1]);
 if(typeof n!=='string'||!finite(v)||!Object.hasOwn(data.queries,k))continue;raw[n]??={};
 const group=['peers','upTime','upCount'].includes(k)?l.peer:k==='partLag'?l.partition:k==='http'?l.status:null;
 if(group!=null){if(!/^(S[12]|[0-9]{1,4})$/.test(group))continue;(raw[n][k]??={})[group]=v}else raw[n][k]=v}
 applyGrafanaChecks(raw,checks,rules);
 for(const [host,obj] of Object.entries(raw)){
  if(!finite(obj.dbTotal))continue;
  const prev=dbCounters.get(host),count=prev?prev.count+(obj.dbTotal>=prev.last?obj.dbTotal-prev.last:obj.dbTotal):0;
  obj.rows=count;dbCounters.set(host,{last:obj.dbTotal,count});
 }
 const f=buildLiveFrame(raw,up);
 return [f,at]}
async function poll(base){
 const controller=new AbortController(), began=Date.now();
 const timeout=setTimeout(()=>controller.abort(),9000);
 let at=began/1000;
 try{
   [liveFrame,at]=await readLive(base,controller.signal);
   liveTime=at;
   lastLiveStatus='최근 수신 '+time(at)+' KST　·　5초 조회';
 }catch(err){
   liveFrame=buildLiveFrame(Object.create(null),[]);
   lastLiveStatus='조회 실패 · '+(err.name==='AbortError'?'응답 시간 초과':err.message)+(liveTime?'　마지막 수신 '+time(liveTime):'');
 }finally{
   clearTimeout(timeout);
 }
 liveHistory.push({ts:at,f:liveFrame});
 if(liveHistory.length>60)liveHistory.shift();
 $('liveInfo').textContent=lastLiveStatus;
 draw();
 liveTimer=setTimeout(()=>poll(base),Math.max(200,5000-(Date.now()-began)));
}
