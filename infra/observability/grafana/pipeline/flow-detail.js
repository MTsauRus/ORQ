// One visual language for the network map and the host diagrams.
function queueParts(a){
 return Object.entries(a.partLag||{}).filter(([,v])=>finite(v)&&v>=0).sort(([x],[y])=>+x-+y);
}
function queuePaint(a,x,y,w,h,mini=false){
 const ps=queueParts(a), ceiling=18000, layers=9, gap=mini?.5:1.4;
 if(!ps.length){
   if(!finite(a.lag))return missing(x+w/2,y+h/2);
   return gaugeTiles(x,y,12,3,fraction(a.lag,500000),gold,w,h);
 }
 const cw=w/ps.length,rh=h/layers;
 return ps.map(([p,v],i)=>{
   const xx=x+i*cw,units=Math.min(layers,v/(ceiling/layers));
   let shapes=archRect(xx,y,cw,h,'transparent',0);
   for(let j=0;j<Math.ceil(units);j++){
     const height=Math.max(.7,(rh-gap)*Math.min(1,units-j));
     shapes+=archRect(xx+gap/2,y+h-j*rh-height,Math.max(.7,cw-gap),height,v>ceiling?'#ff9974':gold,mini?.4:1);
   }
   return mini?shapes:'<g class="partition" data-arch-part="'+p+'" role="button" tabindex="0" aria-label="파티션 '+p+'"><title>P'+p+' · '+val(v,'건')+'</title>'+shapes+'</g>';
 }).join('');
}
function miniQueue(a){
 return '<g class="mini-queue" data-lag="'+(finite(a.lag)?a.lag:'')+'"><title>Kafka 소비 대기 · '+val(a.lag,'건')+'</title>'+
   archRect(8,33,118,28,'#101a20',3)+archText(12,50,'Kafka','queue-label','fill="#b4c2cc" font-size="9"')+
   queuePaint(a,40,35,82,24,true)+'</g>';
}
function signalPressure(a,prefix){
 return a?.levels?.[prefix]??-1;
}
function queuePressure(a){return signalPressure(a,'kafka')}
function workerPressure(a){return signalPressure(a,'store')}
function paintTraffic(d,v,scale,risk=0,tint=mint,mini=false){
 const moving=finite(v)&&v>0,scaled=moving?Math.log1p(v/scale):0;
 const shade=risk>=2?rose:risk===1?gold:tint;
 const wire=risk>0?shade:'#647b87',arrow=mini?'arrow':'arr';
 let s='<g class="traffic" data-pressure="'+risk+'"><path d="'+d+'" fill="none" stroke="'+(mini?'#293842':'#27383f')+'" stroke-width="'+(mini?4:10)+'"/><path d="'+d+'" fill="none" stroke="'+wire+'" stroke-width="1.7" marker-end="url(#'+arrow+')"/>';
 if(moving){
   const count=Math.min(10,Math.max(1,Math.ceil(scaled*2.2)));
   const duration=Math.max(.65,4/(.7+scaled))*(1+risk*.72);
   for(let i=0;i<count;i++)s+='<rect x="-4" y="-2" width="'+(mini?6:9)+'" height="4" rx="2" fill="'+shade+'"><animateMotion rotate="auto" path="'+d+'" dur="'+duration.toFixed(3)+'s" begin="-'+(duration*(i+.4)/count).toFixed(3)+'s" repeatCount="indefinite"/></rect>';
 }
 return s+'</g>';
}
function lanes(id,w,h,count,used,level,caption,footer=''){
 let s=moduleTitle(caption,level,w)+archRect(0,0,w,h,'#14232b',7,'class="housing"');
 if(!finite(used)||!count)return archTarget(id,caption,s+missing(w/2,h/2)+footer);
 const rows=Math.min(32,count),pitch=(h-26)/rows,mid=h/2,left=18,right=w-18;
 const ink=color(level);
 s+='<path d="M0 '+mid+'H'+left+' M'+right+' '+mid+'H'+w+'" stroke="#8fa8b0" stroke-width="2"/>';
 for(let i=0;i<rows;i++){
   const y=13+(i+.5)*pitch,on=i<used,branch=on?ink:'#3c525c',rh=Math.min(11,pitch*.72);
   const path='M'+left+' '+mid+'V'+y+'H'+(left+16)+' M'+(right-16)+' '+y+'H'+right+'V'+mid;
   s+='<path d="'+path+'" fill="none" stroke="'+branch+'" stroke-width="1.4"/>';
   const x=left+16,end=right-16;
   s+=archRect(x,y-rh/2,end-x,rh,on?ink:'#1d2c35',2,'class="'+(id==='store'?'writer-slot':'request-lane')+'" data-used="'+on+'" stroke="'+branch+'"');
   if(on)s+='<path d="M'+(x+4)+' '+y+'H'+(end-4)+'" stroke="#164435" stroke-dasharray="5 15" stroke-width="2"><animate attributeName="stroke-dashoffset" from="0" to="-20" dur="'+(level>0?1.55:.85)+'s" repeatCount="indefinite"/></path>';
 }
 if(used>rows)s+=archText(w-5,h-5,'+','micro','text-anchor="end"');
 return archTarget(id,caption,s+footer);
}
const chartKeys={ingest:['wire','ing','req','body'],kafka:['lag','kIn','kOut'],store:['busy','stored','insSec'],api:['qry'],host:['idle','memUsed','rx','tx'],gen:['genBytes','vehicles'],retry:['retry','lb503'],agent:['chunks','bufferUse','readLogs'],send:['sendBytes','retry','lb503','drops'],lb:['lbBytes','conn','clientAvg'],peers:['peer1','peer2'],s1peer:['peer1','up1'],s2peer:['peer2','up2'],fe:['readRoute'],loading:['insertBytes','dbRate'],db:['dbRate','insertBytes','delay','refused'],parts:['parts','partMax'],merge:['mergeJobs','mergeRows']};
const chartLabels={wire:['수락한 요청 본문','Mb/s'],genBytes:['원문 발생','Mb/s'],sendBytes:['출력 처리','Mb/s'],lb503:['LB 전체 503 · 최근 1분','건'],ing:['수락','줄/s'],req:['처리 중인 요청','건'],body:['본문 예약 메모리','MiB'],lag:['Kafka 대기','건'],kIn:['기록','건/s'],kOut:['소비','건/s'],busy:['writer 점유','자리'],stored:['저장','행/s'],insSec:['INSERT 평균','초'],qry:['조회 처리','건'],idle:['CPU','%'],memUsed:['RAM','GiB'],rx:['수신','Mb/s'],tx:['송신','Mb/s'],gen:['발생','줄/s'],vehicles:['실행 중 OHT','대'],chunks:['버퍼 청크','개'],bufferUse:['버퍼 점유','%'],readLogs:['읽기','건/s'],sent:['전송','건/s'],retry:['재시도','회/s'],drops:['폐기','건/s'],lbBytes:['유입','Mb/s'],conn:['연결','개'],clientAvg:['앞단 대기','초'],peer1:['S1 배정','Mb/s'],peer2:['S2 배정','Mb/s'],up1:['S1 응답','초'],up2:['S2 응답','초'],readRoute:['조회 요청','요청/s'],insertBytes:['초당 적재량','Mb/s'],dbRate:['삽입','행/s'],delay:['지연 INSERT','회/s'],refused:['거부 INSERT','회/s'],parts:['전체 part','개'],partMax:['파티션 최대','개'],mergeJobs:['병합 풀 작업','개'],mergeRows:['병합','행/s'],partition:['선택 파티션','건']};
function chartValue(a,k){
 switch(k){
 case 'insertBytes':case 'genBytes':case 'sendBytes':return mb(a[k]);
 case 'body':return a.body/1048576;case 'insSec':return quotient(a.insSec,a.insCount);
 case 'idle':return cpu(a.idle);case 'memUsed':return finite(a.mem)&&finite(a.avail)?gib(a.mem-a.avail):null;
 case 'wire':case 'rx':case 'tx':case 'lbBytes':return mb(a[k]);case 'bufferUse':return finite(a.bufferFree)?100-a.bufferFree:null;
 case 'vehicles':return active(a);case 'clientAvg':return quotient(a.clientTime,a.clientCount);
 case 'peer1':case 'peer2':return mb(a.peers?.['S'+k.slice(-1)]);
 case 'up1':case 'up2':{const s='S'+k.slice(-1);return quotient(a.upTime?.[s],a.upCount?.[s])}
 case 'partition':return a.partLag?.[part];
 default:return a[k];
 }}
function probeCharts(id,a){
 const keys=chartKeys[id]||[],samples=(held?.history??liveHistory).slice(-20).map(x=>frameForRole(x.f));
 const list=part!==null&&id==='kafka'?['partition',...keys]:keys;
 return list.map(k=>{
 const [label,unit]=chartLabels[k],values=samples.map(f=>chartValue(k==='lb503'?f.LB:f[selected],k)),value=chartValue(k==='lb503'?frame().LB:a,k);
 const max=Math.max(1,...values.filter(finite),k==='busy'?a.slots||0:k==='mergeJobs'?a.mergeMax||0:['idle','bufferUse'].includes(k)?100:0);
 const tone=['lag','retry','chunks','partition','delay','refused','drops'].includes(k)?gold:mint;
 let svg='<path d="M0 36H180" stroke="#3a4c55"/>';let pen='';
 values.forEach((v,i)=>{if(!finite(v)){pen='';return}const x=3+(i*174/Math.max(1,values.length-1)),y=34-31*v/max;
 if(pen)svg+='<path d="M'+pen+' L'+x+' '+y+'" fill="none" stroke="'+tone+'" stroke-width="2"/>';
 svg+='<circle cx="'+x+'" cy="'+y+'" r="'+(i===values.length-1?3:1.2)+'" fill="'+tone+'"/>';pen=x+' '+y});
 return '<div class="trend"><small>'+label+'</small><b>'+val(value,unit,unit==='초'?3:1)+'</b><svg viewBox="0 0 180 38" preserveAspectRatio="none" role="img" aria-label="'+label+' 최근 '+values.length+'개 표본 추세">'+svg+'</svg></div>';
 }).join('');
}
let held=null;
const liveHistory=[];
function holdCurrent(){if(live&&!held){held={f:liveFrame,ts:liveTime,history:liveHistory.slice(-20)};$('unhold').hidden=false}
}
function clearHold(){held=null;$('unhold').hidden=true;if(live)$('liveInfo').textContent=lastLiveStatus}
$('unhold').onclick=()=>{clearHold();draw()};

