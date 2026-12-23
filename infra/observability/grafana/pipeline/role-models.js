// Isometric process models share the same projection and material palette as the server cutaway.
const alloy=['#aac1c9','#63818d','#466572'],graphite=['#536a77','#314653','#243943'],jade=['#b0ebd5','#5aa691','#357566'],brass=['#f6cd8e','#c79653','#88673c'];
const brick=(x,y,z,w,h,depth,finish)=>solid(x,y,z,w,h,depth,...finish);
const bundle=()=>brick(-5,2,0,10,5,7,jade)+strokePath('M0 -3l3 2v5','#d1efe3',1);
function unit3D(id,level,scene,w=172,h=100){
 return archTarget(id,sectionNames[id]||id,moduleTitle(sectionNames[id]||id,level,w)+archRect(-4,-4,w+8,h+8,'transparent',4,'class="model-touch"')+'<g class="process-model">'+scene+'</g>');
}
function scaledModel(n,x,y,scale,level){
 return '<g transform="translate('+x+' '+y+') scale('+scale+')">'+renderEquipment(n,level)+'</g>';
}
function emitter3D(a){
 return scaledModel(selected,-21,-1,1.17,severity(selected,'gen'))+
  glyphFlow('M99 47Q125 30 167 45',a.genBytes,6000000,brick(-2,0,0,9,2,4,jade))+
  archText(8,95,'원문 발생','tiny')+archText(169,95,val(mb(a.genBytes),'Mb/s',1),'ing-value','text-anchor="end"');
}
function packer3D(a){
 let s=brick(2,62,0,138,9,41,graphite);
 for(let i=0;i<6;i++)s+=brick(8+i*19,52,0,7,4,34,alloy);
 s+=brick(62,52,0,11,36,9,alloy)+glyphFlow('M3 55H84',a.readLogs,30000,brick(-4,0,0,11,2,5,jade));
 s+=brick(62,52,30,11,36,9,alloy)+brick(62,19,0,11,7,39,alloy);
 s+=glyphFlow('M87 55H156',a.readLogs,38000,bundle());
 const n=finite(a.chunks)?Math.min(8,Math.ceil(Math.log1p(a.chunks))):0;
 for(let i=0;i<n;i++)s+=brick(104+i*5,72,0,4,6,7,brass);
 return s+archText(5,97,'장비 태그 · 청크 포장','tiny');
}
function dispatch3D(a){
 let s=brick(3,62,0,120,9,36,graphite)+brick(30,52,0,64,16,27,alloy);
 for(let i=0;i<4;i++)s+=brick(36+i*13,38,0,8,4,23,jade);
 return s+glyphFlow('M79 43Q116 40 159 25',a.sendBytes,6000000,bundle())+archText(6,96,'HTTP 전송','tiny')+archText(169,96,val(mb(a.sendBytes),'Mb/s',1),'ing-value','text-anchor="end"');
}
function switch3D(a){
 return scaledModel('LB',-3,-5,1.15,severity(selected,'lb'))+
  glyphFlow('M116 47H164',a.lbBytes,1400000,bundle())+archText(6,95,'활성 연결','tiny')+archText(168,95,val(a.conn,'개'),'ing-value','text-anchor="end"');
}
function fork3D(a){
 let s=brick(6,59,0,46,9,24,graphite);
 for(const [i,name] of ['S1','S2'].entries()){
  const y=i?73:23;
  s+=strokePath('M48 56H68L102 '+y+'H148','#314655',9)+strokePath('M48 53H68L102 '+(y-3)+'H148','#718a95',2)+
    brick(134,y-1,0,16,7,12,alloy)+glyphFlow('M45 51H66L102 '+(y-4)+'H147',a.peers?.[name],1200000,bundle());
 }
 return s;
}
function receiver3D(a,name){
 const delay=quotient(a.upTime?.[name],a.upCount?.[name]);
 return scaledModel(name,72,-7,.92,stageRisk(['lb.unreachable','lb.p95'],finite(delay)))+
  glyphFlow('M7 38H99',a.peers?.[name],1200000,bundle())+archText(5,72,'요청 '+val(mb(a.peers?.[name]),'Mb/s',1),'tiny')+archText(5,89,'응답 '+val(finite(delay)?delay*1000:null,'ms',1),'micro');
}
function screen3D(){
 return brick(20,70,0,61,4,20,graphite)+brick(45,68,0,11,16,6,alloy)+
 brick(8,54,0,83,47,6,alloy)+archRect(14,12,74,38,'#192c37',2)+strokePath('M22 39l12-9 9 2 13-11 11 4 12-6',mint,2.5);
}
function insert3D(a){
 let s=scaledModel('D',49,-4,1.17,severity(selected,'db'))+brick(1,61,0,66,7,24,graphite);
 s+=glyphFlow('M1 57L83 48',a.dbRate,52000,bundle());
 return s+archText(4,96,'배치 삽입','tiny')+archText(168,96,val(a.dbRate,'행/s'),'ing-value','text-anchor="end"');
}
function files3D(a){
 let s='';
 for(let j=0;j<3;j++){
  const x=8+j*43,y=65-j*5;s+=brick(x,y,0,38,5,27,graphite);
 }
 const count=finite(a.partMax)?Math.min(21,Math.ceil(2*Math.log2(1+a.partMax))):0;
 for(let j=0;j<3;j++)for(let k=j;k<count;k+=3){
  const x=8+j*43,y=60-j*5-Math.floor(k/3)*5;s+=brick(x,y,0,36,4,26,j===1?alloy:jade);
 }
 return s+archText(4,95,'저장 조각','tiny')+archText(168,95,val(a.parts,'개'),'ing-value','text-anchor="end"');
}
function loadMeter3D(a){
 const rate=a.insertBytes;
 const bed=brick(8,66,0,139,6,19,graphite);
 const intake=glyphFlow('M12 51H133',rate,2500000,bundle());
 return bed+intake+archText(4,94,val(mb(rate),'Mb/s',1),'ing-value');
}

function auxiliary3D(role,small){
 const f=frame(),obs=role==='O',hosts=liveSelection?.hosts||[],targets=(f.up||[]).filter(r=>hosts.includes(r.metric.host)&&r.metric.job==='prometheus');
 const level=obs&&targets.length?(targets.some(r=>Number(r.value[1])===1)?0:2):-1;
 const geometry=obs?scaledModel('S1',18,-9,1.5,level):at(5,-8,'<g transform="scale(1.4)">'+screen3D()+'</g>');
 const label=obs?'Prometheus':'프런트엔드',help=obs?(level===0?'수집 대상 응답 중':level===2?'수집 대상 응답 없음':'표본 없음'):'배치 위치 · 전용 exporter 없음';
 return '<svg id="machine-svg" viewBox="0 0 '+(small?'340 260':'900 300')+'" role="group" aria-label="'+label+' 내부">'+at(small?82:362,small?86:100,
  archTarget(obs?'observer':'frontend',label,moduleTitle(label,level,170)+archRect(0,-10,175,143,'transparent',3,'class="model-touch"')+'<g class="process-model">'+geometry+'</g>'+archText(0,122,help,'tiny')))+'</svg>';
}

