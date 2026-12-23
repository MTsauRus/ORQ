
'use strict';
const data=MONITOR_METRICS;
const $=id=>document.getElementById(id), nodes=['G1','G2','LB','S1','S2','D'];
const labels={G1:'발생기 1',G2:'발생기 2',LB:'LB + FE',S1:'서버 1',S2:'서버 2',D:'ClickHouse'};
const colors=['#63dfb4','#ffc061','#ff7976'], unknown='#82919e', states=['정상','주의','위험'];
const fmt=(v,digits=0)=>Number.isFinite(v)?v.toLocaleString('ko-KR',{maximumFractionDigits:digits}):'—';
const finite=Number.isFinite, ratio=(a,b)=>finite(a)&&b>0?a/b*100:null;
const mb=v=>finite(v)?v*8/1e6:null, gib=v=>finite(v)?v/1073741824:null;
const pct=v=>finite(v)?fmt(v,1)+'%':'—', cpu=v=>finite(v)?Math.min(100,Math.max(0,100*(1-v))):null;
const val=(n,u='',p=0)=>finite(n)?fmt(n,p)+(u?' '+u:''):'미수집';
const esc=s=>String(s).replace(/[&<>"']/g,x=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[x]));
const time=t=>new Date(t*1000).toLocaleTimeString('ko-KR',{timeZone:'Asia/Seoul',hour12:false});
let selected='S1',stage='ingest',part=null,live=true,liveFrame=null,liveTime=0,serial=0,controller=null,liveTimer=null;
const frame=()=>frameForRole(held?.f||liveFrame);
const stagesFor=n=>n==='O'?['observer']:n==='FE'?['frontend']:n[0]==='G'?['gen','agent']:n==='LB'?['lb','peers']:n==='D'?['db','disk']:n==='S1'?['ingest','kafka','store','api']:['ingest','kafka','store'];
const titles={gen:'로그 발생',agent:'Fluent Bit',lb:'nginx',peers:'업스트림',ingest:'Rust Ingest',kafka:'Kafka',store:'Store writer',api:'조회 API',db:'ClickHouse',disk:'저장 상태'};
const signalMeta=id=>data.signals[id];
const signalName=id=>id.endsWith('.coverage')?(titles[id.split('.')[0]]||id.split('.')[0])+' 수집 상태':signalMeta(id)?.[0]||id;
function signalValue(id,v){const unit=({'percent':'%','s':'초'})[signalMeta(id)?.[3]]||'';
 return val(v,unit,Math.abs(v)<.1?4:2)}
function findings(n){return Object.entries(frame()[n]?.alerts||{}).sort((a,b)=>b[1][0]-a[1][0])}
function severity(n,s){const levels=frame()[n]?.levels||{};
 return s?(levels[s]??-1):Math.max(-1,...Object.values(levels))}
function color(i){return colors[i]||unknown}
function dot(i){return '<i class="dot" style="--c:'+color(i)+'"></i>'}
const groups={G1:[14,38],G2:[14,179],LB:[201,109],S1:[399,38],S2:[399,179],D:[587,109]};
const icons={G:'<rect x="1" y="2" width="24" height="16" rx="2"/><path d="M0 21h26M7 7l3 3-3 3m6 0h6"/>',L:'<circle cx="5" cy="12" r="3"/><path d="M8 12h4l5-7h4m-9 7 5 7h4"/><circle cx="23" cy="5" r="2"/><circle cx="23" cy="19" r="2"/>',S:'<rect x="1" y="2" width="24" height="8" rx="2"/><rect x="1" y="14" width="24" height="8" rx="2"/><path d="M5 6h2m-2 12h2m7-12h7m-7 12h7"/>',D:'<ellipse cx="13" cy="5" rx="11" ry="4"/><path d="M2 5v14c0 5 22 5 22 0V5M2 12c0 5 22 5 22 0"/>'};
function renderMap(){const f=frame();if($('placement').value!=='six'){liveMap(f);return}let paths='';for(const [index,[p,v,c,risk]] of [
 ['M112 79H167Q175 79 175 87V142Q175 150 183 150H221',f.G1.sendBytes,6000000,signalPressure(f.G1,'agent')],['M112 220H167Q175 220 175 212V158Q175 150 183 150H221',f.G2.sendBytes,6000000,signalPressure(f.G2,'agent')],
 ['M314 150H358Q367 150 367 141V87Q367 79 375 79H416',f.LB.peers?.S1,600000,signalPressure(f.S1,'ingest')],['M314 150H358Q367 150 367 159V212Q367 220 375 220H416',f.LB.peers?.S2,600000,signalPressure(f.S2,'ingest')],
 ['M533 79H553Q561 79 561 87V142Q561 150 569 150H624',f.S1.stored,16000,Math.max(workerPressure(f.S1),signalPressure(f.D,'db'))],['M533 220H553Q561 220 561 212V158Q561 150 569 150H624',f.S2.stored,16000,Math.max(workerPressure(f.S2),signalPressure(f.D,'db'))]].entries())paths+=mapRoute(p,v,c,risk,['log','envelope','batch'][Math.floor(index/2)],(index%2)*.44);
 $('map').innerHTML='<svg viewBox="0 0 736 298" role="group" aria-label="6대 파이프라인"><defs><marker id="arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="5" markerHeight="5" orient="auto"><path d="M0 0l8 4-8 4" fill="#8296a5"/></marker></defs>'+mapStages()+paths+nodes.map(n=>{const [x,y]=groups[n],a=f[n],sev=severity(n);return '<g data-pc="'+sixPC.findIndex(pc=>Object.entries(pc.roles).some(([role,hosts])=>nodeFor(role,hosts)===n))+'" data-live-role="'+(n==='LB'?'LB':n[0])+'" transform="translate('+x+' '+y+')" data-health="'+sev+'" class="host '+(n===selected?'selected':'')+'" data-node="'+n+'" role="button" tabindex="0" aria-label="'+n+' '+labels[n]+' '+(states[sev]||'미수집')+' 상세 보기"><title>'+n+' '+(n==='LB'?'분배':labels[n])+'</title>'+hostShape(n)+networkLabels(n,f)+'</g>'}).join('')+'</svg>'+auxiliaryRoleLinks(f.machines)}
function mapStages(){
 const labels=[[14,'로그 발생'],[201,'요청 분배'],[399,'수집 · 저장'],[587,'데이터베이스']];
 return labels.map(([x,label])=>'<g aria-hidden="true">'+archText(x,12,label,'map-stage')+strokePath('M'+x+' 17h132','#31404a',.6)+'</g>').join('');
}
function networkLabels(n,f){
 const a=f[n],lb=f.LB,peer=lb.peers||{};
 const rate=(value)=>finite(value)?fmt(value,1)+' Mb/s':'—';

 const rows=(value)=>finite(value)?fmt(value)+'행/s':'—';
 let metrics;
 if(n==='LB')metrics=[['유입',rate(mb(lb.lbBytes)),'nginx가 받은 전체 수집 요청 크기'],['배정',rate(mb(total(peer.S1,peer.S2))),'S1과 S2에 배정된 요청 크기의 합']];
 else if(n.startsWith('S'))metrics=[['배정',rate(mb(peer[n])),'nginx가 이 서버에 배정한 요청 크기 (헤더 포함)'],['저장',rows(a.stored),'이 서버의 Store가 적재한 행']];
 else if(n==='D')metrics=[['삽입',rows(a.dbRate),'ClickHouse 전체 테이블에 삽입한 행 (시스템 테이블 포함)'],['적재량',rate(mb(a.insertBytes)),'최근 1분 ClickHouse INSERT 바이트 · 시스템 테이블 포함']];
 else metrics=[['발생',rate(mb(a.genBytes)),'OHT가 파일에 쓴 로그'],['전송',rate(mb(a.sendBytes)),'Fluent Bit HTTP 출력이 성공 처리한 레코드 바이트 · HTTP 압축 전']];
 return metrics.map(([label,value,desc],i)=>{
   const cls=i?'net-out':'net-in',y=79+i*15;
   return '<g><title>'+desc+' · '+value+'</title>'+archText(5,y,label,'net-caption')+archText(128,y,value,cls,'text-anchor="end"')+'</g>';
 }).join('');
}
function band(v){return v>=90?2:v>=70?1:0}
function bar(v){return '<span class="bar"><i style="width:'+Math.min(100,Math.max(0,v||0))+'%"></i></span>'}
function capacity(count,used,c,tip){if(!(count>0)||!finite(used))return '<small>표본 없음</small>';let html='';for(let i=0;i<Math.min(100,count);i++)html+='<i class="cell '+(i<used?'fill':'')+'" style="--c:'+c+'" title="'+esc(tip)+'"></i>';return '<div class="cells">'+html+'</div>'}
function kpi(title,v,u,sub){return '<div class="metric"><span class="metric-head">'+title+'</span><strong>'+fmt(v)+'</strong><em>'+u+'</em><details class="metricMore"><summary aria-label="지표 설명">ⓘ</summary><small>'+sub+'</small></details></div>'}
function total(...v){return v.every(finite)?v.reduce((a,b)=>a+b,0):null}
function active(n){return finite(n.running)&&finite(n.vehicles)?n.running*n.vehicles:null}
function summary(){const keepOpen=[...$('kpis').querySelectorAll('details')].map(el=>el.open);const f=frame();$('kpis').innerHTML=kpi('발생 중 OHT',live?liveSum(f,'active','G'):total(active(f.G1),active(f.G2)),'대','실행 중인 발생기의 설정 대수')+kpi('로그 발생',mb(live?liveSum(f,'genBytes','G'):total(f.G1.genBytes,f.G2.genBytes)),'Mb/s','G1 + G2 원문 바이트')+kpi('수집 트래픽',mb(live?liveSum(f,'lbBytes','LB'):f.LB.lbBytes),'Mb/s','LB가 받은 수집 요청 바이트')+kpi('DB 누적 적재',live?liveSum(f,'rows','D'):f.D.rows,'행',live?'연결 이후 · 시스템 INSERT 포함':'재생 구간 증가량 · 시스템 INSERT 포함');
 $('kpis').querySelectorAll('details').forEach((el,i)=>{el.open=!!keepOpen[i]});
 $('placementBar').hidden=false;$('modeTag').textContent='● 실시간 · 5초 조회';$('liveInfo').hidden=false;
 const alerts=f.machines.flatMap((pc,index)=>Object.entries(pc.roles).flatMap(([role,hosts])=>{
   const a=roleFrame(f.raw,hosts);
   return Object.entries(a.alerts||{}).filter(([id])=>roleStage[role].includes(id.split('.')[0])).map(([id,[sev,v]])=>({pc,index,role,id,sev,v}));
 })).sort((a,b)=>b.sev-a.sev);
 $('signalCount').textContent=alerts.length+'개';
 $('signals').innerHTML=alerts.map(({pc,index,role,id,sev,v})=>'<button class="alertbutton" data-pc="'+index+'" data-live-role="'+role+'" data-signal="'+esc(id)+'">'+dot(sev)+' <b>'+esc(pc.name)+' · '+esc(signalName(id))+'</b><span class="sub">'+states[sev]+'　'+signalValue(id,v)+'　›</span></button>').join('')||'<p class="hint">현재 표시할 경고가 없습니다.</p>';
 const phase=$('map').querySelector('svg')?.getCurrentTime()??1;renderMap();for(const svg of $('map').querySelectorAll('svg')){svg.setCurrentTime(phase);if(devicePage||matchMedia('(prefers-reduced-motion: reduce)').matches)svg.pauseAnimations()}}
function kv(k,v){return [k,v]}
function components(id,a){let big='',sub='',visual='',metrics=[],help='',keys=[],level=severity(selected,id);const text=(k,v,u='',p=0)=>kv(k,val(v,u,p));switch(id){
case 'ingest':{const req=ratio(a.req,a.reqMax),bytes=ratio(a.body,a.bodyMax),use=Math.max(req??0,bytes??0);big=val(a.ing,'줄/s');sub='수락한 로그';visual=capacity(20,finite(bytes)?Math.ceil(bytes/5):null,color(band(bytes)),'본문 사용 '+pct(bytes)+' · 한 칸 5%');metrics=[text('수락 처리량',a.ing,'줄/s'),text('요청 본문 유입',mb(a.wire),'Mb/s',2),kv('동시 요청',val(a.req)+' / '+val(a.reqMax)),kv('처리 중 본문',val(a.body/1048576,'MiB',2)+' / '+val(a.bodyMax/1048576,'MiB')),text('바쁨 거절',a.reject,'요청/s',2)];help='칸 하나는 처리 중 본문 상한의 5%입니다. 동시 요청과 본문 사용률은 각각 70%부터 주의, 90%부터 위험입니다.';keys=['req','reqMax','body','bodyMax','ing','wire','reject'];break}
case 'kafka':{big=val(a.lag,'건');sub='소비 대기';let ps=Object.entries(a.partLag||{}).sort((x,y)=>+x[0]-+y[0]);let max=Math.max(1,...ps.map(e=>e[1]));visual='<div class="cells">'+ps.map(([p,v])=>'<i class="cell fill" role="button" tabindex="0" data-p="'+p+'" aria-label="파티션 '+p+' 대기 '+fmt(v)+'건" title="P'+p+' · 대기 '+fmt(v)+'건" style="--c:color-mix(in srgb,#ffc061 '+Math.round(95*v/max)+'%,#33434c)"></i>').join('')+'</div>';metrics=[text('Kafka 기록',a.kIn,'건/s'),text('소비 offset 전진',a.kOut,'건/s'),text('전체 lag',a.lag,'건'),text('최고 미처리 나이',a.age,'초',1)];if(part!==null)metrics.push(text('파티션 '+part+' 대기',a.partLag?.[part],'건'));help='각 칸은 실제 파티션입니다. 현재 샤드에서 대기가 많은 파티션일수록 진합니다. 칸을 눌러 대기 건수를 확인하세요.';keys=['lag','partLag','kIn','kOut','age'];break}
case 'store':{big=val(a.busy)+' / '+val(a.slots);sub='사용 중인 INSERT 자리';const share=ratio(a.busy,a.slots);visual=capacity(a.slots,a.busy,color(share>=97?2:share>=90?1:0),big+'자리 점유 · '+pct(share));metrics=[kv('자리 사용률',pct(share)),text('저장 처리량',a.stored,'행/s'),text('INSERT 평균 시간',a.insCount>0?a.insSec/a.insCount:null,'초',3),text('INSERT 빈도',a.insCount,'회/s',2),text('같은 샤드 Kafka 대기',a.lag,'건')];help='한 칸은 동시 INSERT 한 자리입니다. 계측값은 사용 중인 총수이므로 특정 writer ID를 뜻하지 않습니다. Grafana의 포화 경보는 밀림 1,000건 초과와 3분 지속 점유를 함께 봅니다.';keys=['busy','slots','stored','insSec','insCount'];break}
case 'gen':big=val(mb(a.genBytes),'Mb/s');sub='로그 발생';visual=bar(cpu(a.idle));metrics=[text('실행 중 OHT',active(a),'대'),text('발생 원문 크기',mb(a.genBytes),'Mb/s',2)];help='발생기의 원문 바이트와 압축 후 회선 바이트는 각각 별도로 측정합니다.';keys=['gen','genBytes','vehicles'];break;
case 'agent':big=val(mb(a.sendBytes),'Mb/s');sub='Fluent Bit 전송 성공';visual=bar(ratio(a.sent,a.gen));metrics=[text('출력 처리',mb(a.sendBytes),'Mb/s'),text('재시도',a.retry,'회/s',1),text('VM 송신',mb(a.tx),'Mb/s',1)];help='발생 속도와 전송 속도를 비교하면 발생기 안에 로그가 쌓이는 구간을 찾을 수 있습니다.';keys=['sent','retry','tx'];break;
case 'lb':big=val(mb(a.lbBytes),'Mb/s',1);sub='수집 요청 유입';metrics=[text('동시 연결',a.conn,'개'),...Object.entries(a.http||{}).map(([code,v])=>text('HTTP '+code,v,'요청/s',2))];help='nginx가 받은 수집 요청의 바이트와 HTTP 응답 코드를 표시합니다.';keys=['lbBytes','http','conn'];break;
case 'peers':big=val(mb(a.peers?.S1),'Mb/s',1);sub='S1 배정 요청';visual=bar(ratio(a.peers?.S1,a.lbBytes));metrics=['S1','S2'].map(n=>text(n+' 배정 요청',mb(a.peers?.[n]),'Mb/s',2));help='LB 접근 로그에서 peer별로 집계한 수집 요청 크기입니다.';keys=['peers'];break;
case 'api':big=val(a.qry,'건');sub='처리 중 조회';metrics=[text('처리 중 조회 요청',a.qry,'건')];help='S1의 조회 API는 수집·저장과 독립적으로 동작합니다. 이곳의 경고는 수집 경로와 구분해서 읽습니다.';keys=['qry'];break;
case 'db':big=val(a.dbRate,'행/s');sub='ClickHouse INSERT';metrics=[text('관측 구간 누적',a.rows,'행'),text('초당 삽입',a.dbRate,'행/s'),text('INSERT 실패',a.failed,'회/s',2)];help='ClickHouse 전체 삽입 카운터로 시스템 테이블 INSERT가 포함됩니다.';keys=['dbTotal','dbRate','failed'];break;
case 'disk':big=val(a.parts,'개');sub='활성 part';visual=bar(ratio(a.dbMem,a.mem));metrics=[text('DB 추적 메모리',gib(a.dbMem),'GiB',2),text('활성 part',a.parts,'개'),text('지연된 INSERT',a.delay,'회/s',2)];help='지연 삽입과 활성 part 수를 함께 확인하세요.';keys=['parts','delay','dbMem'];break}
return {big,sub,visual,metrics,help,level,keys}}
function pipelineFlow(a){
 const segments=[['입력',a.ing],['Ingest',a.kIn],['Kafka',a.kOut],['Store',a.stored]];
 return '<div class="innerflow" aria-label="샤드의 처리 흐름">'+segments.map(([name,v])=>'<span>'+name+'</span><i style="--dur:'+Math.max(.6,2.8-Math.log10(1+Math.max(0,v||0))*.36)+'s;--run:'+((v>0)?'running':'paused')+';--alpha:'+(v>0?1:0)+'"><b></b></i>').join('')+'<span>D</span></div>'}
function detail(){const a=frame()[selected];$('dh').textContent=selected+' · '+labels[selected];$('tabs').innerHTML=nodes.map(n=>'<button data-node="'+n+'" class="'+(n===selected?'active':'')+'">'+n+'</button>').join('');const mem=finite(a.mem)&&finite(a.avail)?a.mem-a.avail:null;
 $('resource').innerHTML='<span>CPU　<b class="num">'+pct(cpu(a.idle))+'</b> '+bar(cpu(a.idle))+'</span><span>메모리　<b class="num">'+fmt(gib(mem),1)+' / '+fmt(gib(a.mem),1)+' GiB</b> '+bar(ratio(mem,a.mem))+'</span><span class="sub">VM 수신 '+val(mb(a.rx),'Mb/s',2)+'　·　송신 '+val(mb(a.tx),'Mb/s',2)+'</span>';
 if(selected[0]==='S')$('resource').insertAdjacentHTML('beforeend',pipelineFlow(a));
 $('stages').innerHTML=stagesFor(selected).map(k=>{const c=components(k,a);return '<section title="'+esc(c.metrics.map(([key,v])=>key+' '+v).join(' · '))+'" role="button" tabindex="0" data-stage="'+k+'" aria-label="'+titles[k]+' 상세 수치" class="stage '+(stage===k?'sel':'')+'"><div class="stitle">'+titles[k]+dot(c.level)+'</div><p>'+c.sub+'</p><span class="big">'+c.big+'</span>'+c.visual+'<span class="note">'+(k==='ingest'?'본문 한도 점유':k==='store'?'채운 칸 = 사용 중':k==='kafka'?'파티션별 대기':'세부 수치 보기')+'　›</span></section>'}).join('');
 const c=components(stage,a);const evidence=findings(selected).filter(([id])=>id.split('.')[0]===stage).map(([id,[sev,v]])=>'<p class="hint" style="color:'+color(sev)+'">'+esc(signalName(id))+' · '+signalValue(id,v)+(live?' · '+esc(data.signals[id]?.[1]||''):' · 실험 당시 Grafana 판정')+'</p>').join('');$('inspect').innerHTML='<h3>'+titles[stage]+' 세부 계측</h3><div class="mgrid">'+c.metrics.map(([k,v])=>'<div><small>'+k+'</small><strong>'+v+'</strong></div>').join('')+'</div><p class="hint">'+c.help+'</p>'+evidence+'<details><summary class="hint">Prometheus 지표식</summary>'+c.keys.map(k=>'<p><code>'+esc(data.queries[k])+'</code></p>').join('')+'</details>'}
function draw(){summary();if(devicePage)renderServer()}
function select(n,s){navigate(n,s)}
document.addEventListener('click',e=>{const p=e.target.closest('[data-p]');if(p){part=p.dataset.p;stage='kafka';detail();return}const s=e.target.closest('[data-stage]');if(s){stage=s.dataset.stage;part=null;detail();return}const n=e.target.closest('[data-node]');if(n&&!n.hasAttribute('data-live-role'))select(n.dataset.node,n.dataset.signal?.split('.')[0])});
document.addEventListener('keydown',e=>{if((e.key==='Enter'||e.key===' ')&&e.target.matches('[role="button"]')){e.preventDefault();e.target.dispatchEvent(new MouseEvent('click',{bubbles:true}))}});
$('legend').innerHTML=states.concat('미수집').map((s,i)=>'<span>'+dot(i)+' '+s+'</span>').join('');
