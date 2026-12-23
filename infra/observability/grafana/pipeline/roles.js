// Draw only measured quantities. Shapes are schematic; their scale and units live in the drill-down.
const mint='#67ddba', gold='#ecb764', rose='#ff817c', steel='#253842', grey='#8298a3';
const deviceName=n=>n==='LB'?'LB+FE':n;
const sectionNames={observer:'Prometheus',frontend:'프런트엔드',gen:'OHT 발생기',retry:'재전송',agent:'Fluent Bit',send:'전송',lb:'nginx',peers:'분배',s1peer:'S1',s2peer:'S2',fe:'FE',db:'INSERT',parts:'저장 조각',loading:'초당 적재량',host:'장비 자원'};
function quotient(x,y){return finite(x)&&finite(y)&&y>0?x/y:null}
function fraction(x,scale){return finite(x)?Math.min(1,Math.max(0,x/scale)):null}
function stageRisk(prefixes,available){
 const stage=prefixes[0].split('.')[0];
 if(!available||severity(selected,stage)<0)return -1;
 return Math.max(0,...findings(selected).filter(([id])=>prefixes.some(p=>id===p||id.startsWith(p+'.'))).map(([,v])=>v[0]));
}
function gaugeTiles(x,y,cols,rows,v,shade,w=140,h=65){
 if(!finite(v))return missing(x+w/2,y+h/2);
 let s='';const count=cols*rows,gap=3,cw=(w-gap*(cols-1))/cols,ch=(h-gap*(rows-1))/rows;
 for(let i=0;i<count;i++){
 const portion=Math.max(0,Math.min(1,v*count-i)),left=x+(i%cols)*(cw+gap),top=y+(rows-1-Math.floor(i/cols))*(ch+gap);
 s+=archRect(left,top,cw,ch,steel,2);if(portion>0)s+=archRect(left,top+ch*(1-portion),cw,Math.max(1,ch*portion),shade,2);
 }return s;
}
function missing(x,y){return archText(x,y,'—','tiny','text-anchor="middle" aria-label="미수집"')}
function gaugeLine(x,y,w,p,c){
 return archRect(x,y,w,8,steel,4)+(finite(p)?archRect(x,y,Math.min(w,Math.max(0,p*w)),8,c,4):missing(x+w/2,y));
}
function sendIcon(x,y,shade){return '<path d="M'+x+' '+y+'l26 -11 -9 22 -5 -8 -12 -3z" fill="none" stroke="'+shade+'" stroke-width="2.5"/>'}
function clockIcon(x,y,wait){
 if(!finite(wait))return missing(x,y);
 const fill=fraction(wait,1),r=27,C=2*Math.PI*r;
 return '<circle cx="'+x+'" cy="'+y+'" r="'+r+'" fill="none" stroke="'+steel+'" stroke-width="8"/><circle cx="'+x+'" cy="'+y+'" r="'+r+'" fill="none" stroke="'+(wait>=5?rose:wait>=1?gold:mint)+'" stroke-width="8" stroke-dasharray="'+(C*fill)+' '+C+'" transform="rotate(-90 '+x+' '+y+')"/><path d="M'+x+' '+(y-11)+'v12l9 5" fill="none" stroke="#b8cbd0" stroke-width="2"/>';
}
function stackIcon(x,y,v){
 if(!finite(v))return missing(x+54,y+30);
 let s='';for(let i=0;i<Math.min(8,Math.ceil(v/10));i++){const yy=y+54-i*6;s+=archRect(x+i*2,yy,87,5,i%2?'#6a9caa':'#90bbca',2)}return s;
}
function blockShell(id,level,symbol,w=172,h=100){
 return archTarget(id,sectionNames[id]+' · 자세히 보기',moduleTitle(sectionNames[id],level,w)+archRect(0,0,w,h,'#14232b',9,'class="housing"')+symbol);
}
function at(x,y,content){return '<g transform="translate('+x+' '+y+')">'+content+'</g>'}
function roleEdges(kind,small){
 const f=frame(),a=f[selected],gen=kind==='gen',lb=kind==='lb',m={};
 if(gen){
   m.gen=unit3D('gen',stageRisk(['gen'],finite(a.gen)),emitter3D(a));
   m.agent=unit3D('agent',stageRisk(['agent.buffer','agent.paused','agent.readratio'],finite(a.chunks)),packer3D(a));
   m.send=unit3D('send',stageRisk(['agent.retrying','agent.retrysustained','agent.lost','agent.dropped'],finite(a.sendBytes)),dispatch3D(a));
   const loop=small?'M259 606h24q14 0 14-14V421q0-13-14-13h-24':'M739 282v24q0 14-14 14H462q-14 0-14-14v-22';
   const paths=small?['M170 228v95','M170 427v97','M170 626v79']:['M283 233h103','M560 233h101','M836 233h173'];
   return {stage:[['gen',m.gen],['agent',m.agent],['send',m.send]],edges:paths.map((d,i)=>track(d,[a.readLogs,a.sent,a.sent][i],16000,mint,i===0?stageRisk(["agent.paused","agent.buffer"],true):stageRisk(["agent.retrysustained","agent.dropped"],true))).join('')+archTarget('retry','재전송 · LB 503 응답',track(loop,a.retry,12,'#a9a1b5',stageRisk(['agent.retrysustained','agent.dropped'],true))+strokePath(loop,'transparent',20)+at(...(small?[282,501]:[579,319]),archRect(-19,-10,49,21,'#24313a',10,'class="housing"')+archText(5,5,'↶ 재시도','micro','text-anchor="middle"'))),outer:small?edgeHost(151,714,'L','LB'):edgeHost(1019,216,'L','LB')};
 }
 if(lb){
   const share=quotient(a.peers?.S1,total(a.peers?.S1,a.peers?.S2));
   m.lb=unit3D('lb',stageRisk(['lb.clientwait','lb.clientabort','lb.4xx'],finite(a.conn)),switch3D(a));
   m.peers=unit3D('peers',stageRisk(['lb.unreachable','lb.p95'],finite(share)),fork3D(a));
   const names=['S1','S2'];let sink='';names.forEach((s,i)=>{const wait=quotient(a.upTime?.[s],a.upCount?.[s]);
     const level=stageRisk(['lb.unreachable','lb.p95'],finite(wait));
     const g=deviceLink(s,moduleTitle(s,level,163)+archRect(-4,-36,171,132,'transparent',4,'class="device-hit"')+receiver3D(a,s));
     sink+=at(...(small?[i?175:2,556]:[908,i?262:110]),g)});
 const fe=deviceLink('FE',archRect(0,-10,106,60,'transparent')+at(0,-18,'<g class="process-model" transform="scale(.78)">'+screen3D()+'</g>')+archText(75,23,'FE','tiny'));
   const paths=small?['M170 223v90','M170 419v44l-89 57v32','M170 419v44l89 57v32']:['M405 233h123','M706 233h57l84-83h57','M706 233h57l84 69h57'];
   const queryPath=small?'M273 68v30l-37 26':'M301 107v74';
   return {stage:[['lb',m.lb],['peers',m.peers]],edges:paths.map((d,i)=>track(d,[a.lbBytes,a.peers?.S1,a.peers?.S2][i],650000,mint,i===0?stageRisk(["lb.clientwait"],true):signalPressure(f[i===1?"S1":"S2"],"ingest"))).join('')+track(queryPath,a.readRoute,5,'#9ab8e4'),outer:sink+at(...(small?[238,23]:[248,65]),fe)+['G1','G2'].map((n,i)=>{
     const pos=small?[i?149:49,12]:[51,i?272:144];
     const path=small?(i?'M169 73v48':'M69 73v15l68 32'):(i?'M99 288h22l54-55h55':'M99 163h22l54 70h55');
     return track(path,f[n]?.sendBytes,6000000,mint,signalPressure(f[n],'agent'))+edgeHost(...pos,'G',n);
   }).join('')};
 }
 // INSERT volume and row throughput describe the same writes.
 const partLevel=stageRisk(['db.parts'],finite(a.partMax));

 m.db=unit3D('db',stageRisk(['db.delayed','db.rejected','db.failedinsert'],finite(a.dbRate)),insert3D(a));
 m.parts=unit3D('parts',partLevel,files3D(a));
 m.loading=unit3D('loading',stageRisk(['db.delayed','db.failedinsert'],finite(a.insertBytes)),loadMeter3D(a));
 const paths=small?['M82 64v18l76 36','M258 64v18l-76 36','M170 228v95','M170 427v97']:['M63 167h18l61 66h39','M63 293h18l61-60h39','M355 233h91','M623 233h99'];
 const outer=small?edgeHost(64,10,'S','S1')+edgeHost(238,10,'S','S2'):edgeHost(15,150,'S','S1')+edgeHost(15,276,'S','S2');
 return {stage:[['db',m.db],['loading',m.loading],['parts',m.parts]],edges:paths.map((d,i)=>track(d,[f.S1.stored,f.S2.stored,a.dbRate,a.insertBytes][i],i===3?2500000:16000,mint,i<2?workerPressure(f[i===0?"S1":"S2"]):stageRisk(["db.delayed","db.rejected","db.parts"],true))).join(''),outer};
}
function deviceDrawing(a,small){
 const kind=selected.startsWith('G')?'gen':selected==='LB'?'lb':'db';
 const shape=roleEdges(kind,small),lb=kind==='lb';
 const positions=small?(lb?[[84,123],[84,317]]:[[84,126],[84,325],[84,526]]):
  kind==='gen'?[[110,182],[388,182],[663,182]]:lb?[[232,182],[531,182]]:[[182,182],[448,182],[725,182]];
 const height=small?(kind==='gen'?799:687):409,width=small?340:1160;
 const border=small?(kind==='gen'?[14,66,312,610]:lb?[11,8,318,457]:[14,86,312,570]):
  kind==='gen'?[60,69,850,282]:lb?[171,39,592,311]:[136,74,831,273];
 let s='<defs><marker id="arr" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="5" markerHeight="5" orient="auto"><path d="M0 0l8 4-8 4" fill="#8ea7ad"/></marker></defs>';
 s+=archRect(...border,'#101c24',12,'stroke="#3a525d" stroke-dasharray="5 5"')+shape.edges+shape.outer;
 shape.stage.forEach(([,module],i)=>{s+=at(...positions[i],module)});
 return '<svg id="machine-svg" viewBox="0 0 '+width+' '+height+'" role="group" aria-label="'+deviceName(selected)+' 내부 흐름">'+(kind==='db'&&!small?at(90,0,s):s)+'</svg>';
}
function roleProbe(id,a){
 const field=(k,v,u='',p=1)=>[k,val(v,u,p)];
 const host=[field('VM CPU',cpu(a.idle),'%'),field('메모리 사용',finite(a.mem)&&finite(a.avail)?gib(a.mem-a.avail):null,'GiB'),field('VM 수신',mb(a.rx),'Mb/s',2),field('VM 송신',mb(a.tx),'Mb/s',2)];
 const extra={
 observer:[[['관측 대상',(frame().up||[]).filter(r=>liveSelection?.hosts.includes(r.metric.host)&&r.metric.job==='prometheus').map(r=>Number(r.value[1])===1?'응답 중':'응답 없음').join(', ')||'미수집']],'실험 Prometheus의 self scrape 상태입니다.'],
 frontend:[[['배치 PC',liveSelection?.name||'—'],['전용 지표','미수집']],'실험 배치에 설정한 FE 위치입니다. 브라우저 렌더링 성능은 별도 계측이 없습니다.'],
 host:[host,'CPU와 메모리는 VM 기준입니다. 송수신은 cAdvisor가 측정한 VM eth0 트래픽입니다.'],
 gen:[[field('발생 중 OHT',active(a),'대',0),field('원문 발생',mb(a.genBytes),'Mb/s')],'레일에 매달린 OHT가 원문 로그를 파일에 씁니다. 날아가는 줄의 개수와 속도는 초당 발생 줄 수, 줄의 너비는 줄당 평균 바이트입니다.'],
 agent:[[field('읽은 로그',a.readLogs,'건/s'),field('파일시스템 청크',a.chunks,'개',0),field('최대 출력 버퍼 점유',finite(a.bufferFree)?100-a.bufferFree:null,'% ',2)],'Fluent Bit가 파일을 tail하면서 raw에 source, offset, device_id와 수집 시각을 붙입니다. 봉투 아래 눈금은 디스크 청크 수를 로그 눈금으로 표시합니다.'],
 send:[[field('HTTP 출력 처리',mb(a.sendBytes),'Mb/s'),field('재시도',a.retry,'회/s'),field('폐기',a.drops,'건/s'),field('VM 송신',mb(a.tx),'Mb/s')],'전송량은 Fluent Bit가 성공 처리한 레코드 바이트(HTTP 압축 전)입니다. 출구에서 나가는 묶음은 HTTP 출력량을, 돌아오는 경로는 재시도 빈도를 보여줍니다.'],
 lb:[[field('수집 요청 바이트',mb(a.lbBytes),'Mb/s'),field('활성 연결',a.conn,'개',0),field('앞단 평균 대기',quotient(a.clientTime,a.clientCount),'초',3),...Object.entries(a.http||{}).map(([k,v])=>field('HTTP '+k,v,'요청/s',2))],'nginx 장비 앞쪽으로 나가는 묶음은 수집 요청 바이트에 비례합니다. 아래 수치는 실제 활성 연결 수입니다.'],
 peers:[['S1','S2'].map(s=>field(s+' 배정 요청',mb(a.peers?.[s]),'Mb/s',2)),'두 갈래의 입자 밀도는 LB가 각 서버에 배정한 수집 요청 바이트에 비례합니다.'],
 fe:[[field('LB 조회 경로',a.readRoute,'요청/s',2)],'FE의 조회 경로입니다. FE와 nginx 사이에 표시한 활동은 LB가 관측한 조회 요청입니다. 화면 렌더링 시간과 정적 파일 트래픽은 별도 계측이 없습니다.'],
 loading:[ [field('초당 적재량',mb(a.insertBytes),'Mb/s',2),field('초당 삽입 행',a.dbRate,'행/s',0)],'최근 1분 동안 ClickHouse가 INSERT로 받은 바이트입니다. 시스템 테이블도 포함합니다. 디스크 점유 증가량과는 별도로 측정합니다.'],
 db:[[field('초당 적재량',mb(a.insertBytes),'Mb/s',2),field('삽입 속도',a.dbRate,'행/s',0),field('구간 누적',a.rows,'행',0),field('지연 INSERT',a.delay,'회/s',2),field('거부 INSERT',a.refused,'회/s',2),field('실패 INSERT',a.failed,'회/s',2)],'테이블 격자로 들어가는 묶음은 초당 삽입 행 수에 따라 움직입니다. ClickHouse 전체 INSERT에는 시스템 테이블이 포함됩니다.'],
 parts:[[field('전체 활성 part',a.parts,'개',0),field('단일 파티션 최대',a.partMax,'개',0)],'part는 MergeTree가 디스크에 기록한 데이터 조각입니다. 겹친 파일은 단일 파티션 최대 조각 수를 로그 눈금으로 표시합니다. 병합 작업이 여러 조각을 새 조각으로 합칩니다.'],
 merge:[[field('백그라운드 작업',a.mergeJobs,'개',0),field('풀 크기',a.mergeMax,'자리',0),field('병합 속도',a.mergeRows,'행/s',0)],'칸 하나는 병합·뮤테이션 풀 한 자리입니다. 채운 칸은 실제 작업 수입니다. 병합은 이미 저장된 part를 다시 쓰므로 신규 INSERT와 분리해 읽습니다.']
 };
 if(id==='s1peer'||id==='s2peer'){const s=id==='s1peer'?'S1':'S2';
 return {metrics:[field('배정 요청 크기',mb(a.peers?.[s]),'Mb/s'),field('응답 관측',a.upCount?.[s],'요청/s'),field('응답 평균',quotient(a.upTime?.[s],a.upCount?.[s]),'초',3)],help:'가는 화살표는 배정된 수집 요청 바이트, 돌아오는 화살표의 시간은 nginx에서 관측한 평균 업스트림 응답 시간입니다.'}}
 if(id==='retry')return {metrics:[field('이 장비 재시도',a.retry,'회/s',2),field('LB 전체 HTTP 503 · 최근 1분',frame().LB.lb503,'건',1)],help:'Fluent Bit는 5xx·408·429 또는 연결 실패 후 청크를 다시 전송합니다. 503은 nginx 전체 수집 응답에서 집계합니다. 발생기별 503은 수집하지 않습니다.'};
 return extra[id]?{metrics:extra[id][0],help:extra[id][1]}:components(id,a);
}
