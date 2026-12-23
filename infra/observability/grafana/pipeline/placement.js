// Placement describes deployment, not liveness. Multiple role routes may share a host label.
const twoPC=[
 {name:'A',roles:{G:['gen-1'],O:['obs-server'],FE:[]}},
 {name:'B',roles:{LB:['dist-app','lb-1'],S:['dist-app','dist-q'],D:['dist-d']}}
];
const sixPC=[
 {name:'G1',roles:{G:['gen-1'],O:['obs-server']}},{name:'G2',roles:{G:['GEN999']}},
 {name:'LB+FE',roles:{LB:['lb-1'],FE:[]}},{name:'S1',roles:{S:['dist-app','dist-q']}},
 {name:'S2',roles:{S:['dist-app-2','dist-q-2']}},{name:'D',roles:{D:['dist-d']}}
];
const roleJob={runner:'G',fluentbit:'G',lb:'LB','oht-backend':'S',kafka:'S',clickhouse:'D',prometheus:'O'};
const roleStage={G:['gen','agent'],S:['ingest','kafka','store','api'],D:['db'],LB:['lb'],O:[],FE:[]};
const canonical={G:'G1',LB:'LB',S:'S1',D:'D',FE:'FE',O:'O'};
let customPlacement=null,liveSelection=null;
function deployment(up){
 switch($('placement').value){
 case 'two':return twoPC;case 'six':return sixPC;case 'custom':return customPlacement||[];
 default:{
  const hosts=new Map();
  for(const r of up){const {host,job}=r.metric,role=roleJob[job];if(!host||!role)continue;
   if(!hosts.has(host))hosts.set(host,{name:host,roles:{}});
   hosts.get(host).roles[role]=[host];
  }
  return [...hosts.values()].sort((a,b)=>a.name.localeCompare(b.name));
 }}
}
function nodeFor(role,hosts){
 if(role==='S'&&hosts.includes('dist-app-2'))return 'S2';
 if(role==='G'&&hosts.includes('GEN999'))return 'G2';
 return canonical[role];
}
function roleFrame(raw,hosts){
 const merged={};
 for(const host of hosts){
  const obj=raw?.[host];if(!obj)continue;
  for(const [k,v] of Object.entries(obj)){
   if(k==='alerts'||k==='levels'){const target=merged[k]??={};for(const [id,item] of Object.entries(v)){
     if(k==='alerts'?(!target[id]||target[id][0]<item[0]):(target[id]??-1)<item)target[id]=item}}
   else if(typeof v==='object'){merged[k]={...v,...merged[k]}}
   else if(merged[k]===undefined)merged[k]=v;
  }
 }
 return merged;
}
function buildLiveFrame(raw,up){
 const f=Object.fromEntries(nodes.map(n=>[n,{}]));
 const machines=deployment(up);
 for(const pc of machines)for(const [role,hosts] of Object.entries(pc.roles)){
  const id=nodeFor(role,hosts);if(id)f[id]=roleFrame(raw,hosts);
 }
 return Object.assign(f,{machines,raw,up});
}
function hasTarget(f,role,hosts){
 return (f.up||[]).some(r=>hosts.includes(r.metric.host)&&roleJob[r.metric.job]===role&&Number(r.value[1])===1);
}
function liveMap(f){
 const grouped=f.machines||[];
 $('map').innerHTML='<div class="physical-grid">'+grouped.map((pc,i)=>'<section class="physical"><h3>'+esc(pc.name)+'</h3><div>'+Object.entries(pc.roles).map(([role,hosts])=>{
 const id=nodeFor(role,hosts),up=hasTarget(f,role,hosts),a=roleFrame(f.raw,hosts);
 const lev=Math.max(-1,...roleStage[role].map(stage=>a.levels?.[stage]??-1)),tone=up?(lev<0?mint:color(lev)):unknown;
 const source=role==='FE'?'배치 설정':up?(lev>0?states[lev]:'수집 중'):'표본 없음';

 const graphic=role==='FE'?'<svg viewBox="0 0 134 72">'+screen3D()+'</svg>':id?'<svg viewBox="0 0 134 72" aria-hidden="true">'+(role==='O'?renderEquipment('S1',lev):mainMachine(id,lev,up?a:{}))+'</svg>':'';
 return '<button class="physical-role" data-pc="'+i+'" data-live-role="'+role+'" style="--role-tone:'+tone+'">'+graphic+'<strong>'+esc(role)+'</strong><small>'+source+'</small>'+
 (role==='D'?'<small>적재량 '+val(mb(a.insertBytes),'Mb/s',1)+'</small>':role==='G'?'<small>발생 '+val(mb(a.genBytes),'Mb/s',1)+' · 전송 '+val(mb(a.sendBytes),'Mb/s',1)+'</small>':'')+'</button>';
 }).join('')+'</div></section>').join('')+'</div>'+placementRoute(grouped,f)+(grouped.length?'':'<p class="hint">현재 관측된 역할이 없습니다.</p>');
}
function placementRoute(machines,f){
 const stages=['G','LB','S','D'];
 const groups=stages.map(role=>machines.flatMap((pc,i)=>pc.roles[role]?[{pc,i,role,hosts:pc.roles[role]}]:[]));
 if(groups.filter(g=>g.length).length<2)return '';
 return '<div class="placement-route" aria-label="배치별 로그 경로">'+groups.map((group,k)=>{
  const links=group.map(({pc,i,role,hosts})=>{
   const a=roleFrame(f.raw,hosts),rate=role==='G'?mb(a.sendBytes):role==='LB'?mb(a.lbBytes):role==='S'?mb(a.wire):a.dbRate;
   const up=hasTarget(f,role,hosts);
   return '<button data-pc="'+i+'" data-live-role="'+role+'"><b>'+esc(pc.name)+' · '+role+'</b><small>'+val(up?rate:null,role==='D'?'행/s':'Mb/s',1)+'</small></button>';
  }).join('');
  let connector='';
  if(k&&groups[k-1].length&&group.length){
   const previous=groups[k-1],samples=previous.filter(p=>hasTarget(f,p.role,p.hosts)).map(p=>roleFrame(f.raw,p.hosts));
   const rates=samples.map(a=>k===1?a.sendBytes:k===2?Object.values(a.peers||{}).filter(finite).reduce((sum,v)=>sum+v,0):a.stored).filter(finite);
   const level=Math.max(-1,...samples.map(a=>signalPressure(a,['','agent','lb','store'][k])));
   connector='<svg class="live-route" viewBox="0 0 74 20" aria-hidden="true">'+mapRoute('M4 10H67',rates.reduce((sum,v)=>sum+v,0),[0,6000000,1200000,16000][k],level,['','log','envelope','batch'][k])+'<path d="m66 6 6 4-6 4" fill="none" stroke="#93a7b2"/></svg>';
  }
  return connector+'<div>'+(links||'<small>'+stages[k]+' 미배치</small>')+'</div>';
 }).join('')+'</div>';
}
function frameForRole(f){
 if(!liveSelection||!f?.raw)return f;
 const {id,hosts}=liveSelection;
 return {...f,[id]:roleFrame(f.raw,hosts)};
}
function switchPlacement(){
 liveSelection=null;clearHold();
 if(!live)return;
 liveFrame=buildLiveFrame(liveFrame.raw||{},liveFrame.up||[]);
 if(devicePage)history.replaceState(null,'',location.href.split('#')[0]);
 applyRoute();
}
$('placement').onchange=()=>{if($('placement').value==='custom'&&!customPlacement){$('placementFile').click()}switchPlacement()};
$('uploadPlacement').onclick=()=>$('placementFile').click();
$('placementFile').onchange=async e=>{
 try{const file=e.target.files[0];if(!file)return;const cfg=JSON.parse(await file.text());
 if(!Array.isArray(cfg)||!cfg.length||cfg.some(pc=>typeof pc.name!=='string'||!pc.roles||!Object.keys(pc.roles).length||Object.entries(pc.roles).some(([r,h])=>!Object.hasOwn(roleStage,r)||!Array.isArray(h)||h.some(x=>typeof x!=='string'))))throw Error('장비 name과 roles를 확인하세요.');
 customPlacement=cfg;$('placement').value='custom';switchPlacement();
 }catch(err){$('liveInfo').textContent='배치 파일 오류 · '+err.message}finally{e.target.value=''}
};
document.addEventListener('click',e=>{
 const btn=e.target.closest('[data-live-role]');if(!btn)return;
 const f=frame(),role=btn.dataset.liveRole,pc=f.machines[Number(btn.dataset.pc)],hosts=pc.roles[role],id=nodeFor(role,hosts);

 $('physicalInfo').hidden=true;liveSelection={id,hosts,name:pc.name,role};navigate(id,btn.dataset.signal?.split('.')[0]);
});


function liveSum(f,key,role){
 const hosts=new Set((f.machines||[]).flatMap(pc=>pc.roles[role]||[])),values=[];
 for(const host of hosts){const a=f.raw?.[host]||{};const v=key==='active'?active(a):a[key];if(finite(v))values.push(v)}
 return values.length?values.reduce((a,b)=>a+b,0):null;
}

function auxiliaryRoleLinks(machines){
 const links=machines.flatMap((pc,index)=>Object.keys(pc.roles).filter(role=>role==='O'||role==='FE').map(role=>
   '<button data-pc="'+index+'" data-live-role="'+role+'">'+esc(pc.name)+' · '+role+'</button>'));
 return '<div class="placement-route">'+links.join('')+'</div>';
}
