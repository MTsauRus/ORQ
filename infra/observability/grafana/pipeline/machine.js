// Dedicated device route, shared experiment clock and live source.
let devicePage = null;
let pinnedModule = null;
let archReturnHash = null;
const compactArchitecture = matchMedia('(max-width: 680px)');
function archText(x,y,label,cls='alabel',extra=''){
  return '<text x="'+x+'" y="'+y+'" class="'+cls+'" '+extra+'>'+esc(label)+'</text>';
}
function archRect(x,y,w,h,fill,rx=2,extra=''){
  return '<rect x="'+x+'" y="'+y+'" width="'+w+'" height="'+h+'" rx="'+rx+'" fill="'+fill+'" '+extra+'/>';
}
function archTarget(id,title,content){
  return '<g data-module="'+id+'" role="button" tabindex="0" class="module" aria-label="'+esc(title)+'"><title>'+esc(title)+'</title>'+content+'</g>';
}
function track(d,rate,scale=16000,tint=mint,risk=0){
 return paintTraffic(d,rate,scale,risk,tint);
}
function moduleTitle(name,status,w){
 return archText(0,-19,name,'mtitle')+'<circle cx="'+(w-7)+'" cy="-26" r="5" fill="'+color(status)+'"/>';
}
function deviceLink(n,content){
 if(live){
  const role=/^[GS]\d+$/.test(n)?n[0]:n;
  const candidates=frame().machines.filter(pc=>Object.hasOwn(pc.roles,role));
  const named=candidates.filter(pc=>pc.name===n);
  const mapped=candidates.filter(pc=>nodeFor(role,pc.roles[role])===n);
  let pc=named.length===1?named[0]:mapped.length===1?mapped[0]:null;
  if(!pc&&candidates.length===2&&/^[GS][12]$/.test(n)){
   const second=candidates.find(p=>p.name===role+'2'||nodeFor(role,p.roles[role])===role+'2');
   pc=second?(n.endsWith('2')?second:candidates.find(p=>p!==second)):candidates[Number(n[1])-1];
  }
  if(!pc)return '<g opacity=".55"><title>'+esc(n)+' · 배치 미확인</title>'+content+'</g>';
  const placed=frame().machines.indexOf(pc);
  return '<g class="device-link" role="button" tabindex="0" data-live-role="'+role+'" data-pc="'+placed+'" aria-label="'+esc(pc.name+' · '+role+' 내부 보기')+'"><title>'+esc(pc.name+' · '+role+' 내부 보기')+'</title>'+content+'</g>';
 }
 return '<g class="device-link" data-device-link="'+n+'" role="button" tabindex="0" aria-label="'+n+' 내부 보기"><title>'+n+' 내부 보기</title>'+content+'</g>';
}
function edgeHost(x,y,kind,label){
 const n=kind==='L'?'LB':kind==='D'?'D':label;
 return at(x-20,y-4,deviceLink(n,archRect(4,-4,76,68,'transparent',4,'class="device-hit"')+'<g transform="scale(.63)">'+renderEquipment(n)+'</g>'+archText(41,57,label,'tiny','text-anchor="middle"')));
}
function apiModule(a){
 const col=color(severity(selected,'api'));
 return archTarget('api','조회 API · '+val(a.qry,'건')+' 처리 중',archRect(0,0,135,34,'#18232b',4,'class="housing"')+'<circle cx="13" cy="17" r="3.5" fill="'+col+'"/>'+archText(26,22,'조회 API','tiny')+archText(118,22,'↗','tiny','text-anchor="end"'));
}
function archDrawing(a,small){
 const p=small?{width:340,height:911,host:[14,73,312,758],ing:[72,139],k:[27,381],s:[67,630],lb:[148,5],d:[149,847]}:
 {width:1160,height:449,host:[89,48,979,331],ing:[138,151],k:[411,151],s:[777,151],lb:[12,212],d:[1106,212]};
 const [hx,hy,hw,hh]=p.host;
 let svg='<defs><marker id="arr" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="5" markerHeight="5" orient="auto"><path d="M0 0l8 4-8 4" fill="#8ea7ad"/></marker></defs>';
 svg+=archRect(hx,hy,hw,hh,'#111c24',12,'stroke="#435b69" stroke-dasharray="5 5"');
 const lines=small?['M168 60V70H45V220H72','M268 220H292V335H16V462H27','M313 462H324V581H34V711H67','M272 711H295V824H169V846']:
 ['M55 231H137','M335 231H410','M698 231H776','M983 231H1103'];
 const risks=[signalPressure(a,'ingest'),signalPressure(a,'ingest'),queuePressure(a),Math.max(workerPressure(a),signalPressure(frame().D,'db'))];
 [a.ing,a.kIn,a.kOut,a.stored].forEach((v,i)=>svg+=track(lines[i],v,16000,mint,risks[i]));
 for(const [pos,markup] of [[p.ing,scanner(a)],[p.k,partitionRack(a)],[p.s,writerBank(a)]])
   svg+='<g transform="translate('+pos[0]+' '+pos[1]+')">'+markup+'</g>';
 svg+=edgeHost(...p.lb,'L','LB')+edgeHost(...p.d,'D','D');
 if(selected==='S1'){
   const [x,y]=small?[178,81]:[902,63];
   svg+='<g transform="translate('+x+' '+y+')">'+apiModule(a)+'</g>';
 }
 return '<svg id="machine-svg" viewBox="0 0 '+p.width+' '+p.height+'" role="group" aria-label="'+selected+' 내부 로그 처리 경로">'+svg+'</svg>';
}
function renderServer(){
 const a=frame()[selected]||{},aux=selected==='O'||selected==='FE',level=selected==='O'&&liveSelection&&hasTarget(frame(),'O',liveSelection.hosts)?0:severity(selected);
 $('machineTitle').textContent=(liveSelection?liveSelection.name+' · '+liveSelection.role:deviceName(selected))+' 내부 흐름';
 const hits=findings(selected);
 $('machineStatus').innerHTML=dot(level)+(states[level]||'미수집');
 $('hostReasons').innerHTML=hits.map(([id,pair])=>reasonRow(id,pair)).join('')||'<small>현재 시점에 기록된 주의·위험 신호가 없습니다.</small>';
 $('reasonSummary').textContent='관측 신호 '+hits.length+'개'+(hits.length?' · '+signalName(hits[0][0]):'');
 const mem=finite(a.mem)&&finite(a.avail)?ratio(a.mem-a.avail,a.mem):null;
 $('machineLoads').innerHTML='<button id="hostProbe" aria-label="장비 자원 자세히"><span>'+resourceIcon('CPU')+' CPU '+pct(cpu(a.idle))+' '+bar(cpu(a.idle))+'</span><span>'+resourceIcon('RAM')+' RAM '+pct(mem)+' '+bar(mem)+'</span></button>';
 $('hostProbe').onclick=()=>openProbe('host');
 $('machineLoads').hidden=aux;
 const server=selected.startsWith('S');
 $('flowLegend').hidden=aux;
 $('flowLegend').innerHTML='<span><i style="border-radius:50%;background:#67ddba"></i>이동 중</span><span><i style="background:#ecb764"></i>소비 대기</span>'+(server?'<span><i style="background:#72ddbd;border-radius:1px;width:16px;height:5px"></i>writer 사용 중</span><span><i style="border:1px solid #607582;background:#1d2c35"></i>빈 자리</span>':'');
 if(held)$('liveInfo').textContent='선택 시점 '+time(held.ts)+' KST';
 const root=$('machineDiagram'),focused=document.activeElement;
 const focusSelector=root.contains(focused)?(focused.dataset.archPart!==undefined?'[data-arch-part="'+focused.dataset.archPart+'"]':focused.dataset.module?'[data-module="'+focused.dataset.module+'"]':null):null;
 root.innerHTML=aux?auxiliary3D(selected,compactArchitecture.matches):selected.startsWith('S')?archDrawing(a,compactArchitecture.matches):deviceDrawing(a,compactArchitecture.matches);
 const diagram=$('machine-svg');
 if(matchMedia('(prefers-reduced-motion: reduce)').matches){
   diagram.setCurrentTime(1.05);diagram.pauseAnimations();
 }
 if(focusSelector)root.querySelector(focusSelector)?.focus({preventScroll:true});
 if(pinnedModule)renderProbe();
}
function renderProbe(){
 const a=frame()[selected]||{}, c=roleProbe(pinnedModule,a);
 $('probeTitle').textContent=pinnedModule==='kafka'&&part!==null?'Kafka · 파티션 '+part:(sectionNames[pinnedModule]||titles[pinnedModule]);
 $('probeValues').innerHTML=c.metrics.map(([k,v])=>'<div><small>'+esc(k)+'</small><strong>'+esc(v)+'</strong></div>').join('');
 $('probeCharts').innerHTML=probeCharts(pinnedModule,a);
 $('probeNote').textContent=pinnedModule==='ingest'?'빈 줄까지 합쳐 설정된 동시 요청 상한입니다. 요청 수 범위가 단계마다 커지며, 마지막 줄 끝이 실제 상한입니다. 요청 본문 메모리는 현재 처리 중인 요청들이 압축 해제 후 예약한 바이트를 합친 값입니다.':c.help;
 $('machineDiagram').querySelectorAll('[data-module]').forEach(el=>el.classList.toggle('pinned',el.dataset.module===pinnedModule));
 const scope={observer:[],frontend:[],agent:['agent.buffer','agent.paused','agent.readratio'],send:['agent.retrying','agent.retrysustained','agent.lost','agent.dropped'],retry:['agent.retrying','agent.retrysustained','agent.lost','agent.dropped'],lb:['lb.clientwait','lb.clientabort','lb.4xx'],peers:['lb.unreachable','lb.p95'],s1peer:['lb.unreachable','lb.p95'],s2peer:['lb.unreachable','lb.p95'],fe:[],parts:['db.parts'],loading:['db.delayed','db.failedinsert'],db:['db.failedinsert','db.delayed','db.rejected']};
 const signals=scope[pinnedModule]||[pinnedModule];
 const hits=findings(selected).filter(([id])=>pinnedModule==='host'||signals.some(key=>id===key||id.startsWith(key+'.')||id===key.split('.')[0]+'.coverage'));
 const ingest=pinnedModule==='ingest';
 const thresholds=ingest&&signalMeta('ingest.satreq')?'<small>요청 '+val(a.req,'건')+' / 한도 '+val(a.reqMax,'건')+'　'+pct(ratio(a.req,a.reqMax))+'　·　'+esc(signalMeta('ingest.satreq')[1])+' (%)</small>':'';
 const explanation=ingest?'<p class="ing-def">처리 중인 요청은 Ingest가 받아서 아직 응답하지 않은 HTTP 요청입니다. 한 요청에 로그 여러 줄이 들어갈 수 있습니다.</p><p class="ing-def">로그가 차지한 메모리는 이 요청들의 압축을 푼 본문을 위해 예약한 공간입니다. 현재 '+val(finite(a.body)?a.body/1048576:null,'MiB',2)+' / 한도 '+val(finite(a.bodyMax)?a.bodyMax/1048576:null,'MiB')+'입니다.</p>':'';
 $('probeAlerts').innerHTML=(hits.length?hits.map(([id,pair])=>reasonRow(id,pair)).join(''):'<small>'+(!signals.length?'이 요소 전용 경보 없음':severity(selected,signals[0].split('.')[0])<0?'이 단계의 관측 상태를 확인할 수 없습니다.':'이 요소에 발생한 경보 없음')+'</small>')+explanation+thresholds;
}
function reasonRow(id,[sev,v]){
 const meta=signalMeta(id),coverage=id.endsWith('.coverage');
 const what=coverage?(sev===2?'수집 대상 전체 응답 없음':'일부 수집 대상 응답 없음'):meta?.[2];
 return '<div class="reason"><b>'+dot(sev)+' '+states[sev]+' · '+esc(signalName(id))+'</b>'+
   '<span>'+(coverage?'':esc(signalValue(id,v))+'　')+esc(meta?.[1]||'')+'</span><small>'+esc(what||'')+'</small></div>';
}
function openProbe(id,p=null){
 if(pinnedModule!==id)$('probeMore').open=false;
 pinnedModule=id;part=p;$('probe').hidden=false;renderProbe();
 const charts=$('probeCharts').childElementCount?$('probeCharts'):$('probe');
 if(!chartKeys[id])$('probeMore').open=true;
 if(charts.getBoundingClientRect().bottom>window.innerHeight)charts.scrollIntoView({block:'nearest'});
}
function applyRoute(){
 const n=location.hash.slice(1);devicePage=(nodes.includes(n)||['FE','O'].includes(n))?n:null;
 $('probe').hidden=true;
 if(!devicePage){liveSelection=null;clearHold()}
 else if(live)liveSelection=history.state?.selection??null;
 pinnedModule=null;part=null;
 if(devicePage){if(selected!==n){selected=n;stage=stagesFor(n)[0]}}
 document.body.classList.toggle('inside',!!devicePage);
 $('machine').hidden=!devicePage;$('detail').hidden=true;
 $('navBack').hidden=!devicePage;
 draw();window.scrollTo(0,0);
}
function navigate(n,s){
 if(!devicePage)holdCurrent();
 selected=n;stage=stagesFor(n).includes(s)?s:stagesFor(n)[0];part=null;
 const dest={machine:n,selection:live?liveSelection:null};
 if(location.hash!=='#'+n||history.state?.selection?.name!==dest.selection?.name){archReturnHash=location.hash;history.pushState(dest,'','#'+n)}
 applyRoute();
 if(s)openProbe(stage);
}
$('navBack').onclick=()=>{
 if(archReturnHash===''&&history.state?.machine){history.back();return}
 history.replaceState(null,'',location.href.split('#')[0]);applyRoute();
};
window.addEventListener('popstate',applyRoute);
window.addEventListener('hashchange',applyRoute);
$('machineDiagram').addEventListener('click',e=>{
 const device=e.target.closest('.device-link');
 if(device){if(device.dataset.deviceLink)navigate(device.dataset.deviceLink);return}
 const target=e.target.closest('[data-module]');if(!target)return;
 openProbe(target.dataset.module,e.target.closest('[data-arch-part]')?.dataset.archPart??null);
});
function closeProbe(){pinnedModule=null;part=null;$('probe').hidden=true;
 $('machineDiagram').querySelectorAll('.pinned').forEach(el=>el.classList.remove('pinned'))}
$('probeClose').onclick=closeProbe;
document.addEventListener('keydown',e=>{if(e.key==='Escape'&&!$('probe').hidden)closeProbe()});
compactArchitecture.addEventListener('change',()=>{if(devicePage)renderServer()});
