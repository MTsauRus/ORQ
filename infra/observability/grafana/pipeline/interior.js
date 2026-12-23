// Orthographic cutaway. Every scanner, bin, log layer and writer has vertices in 3D.
function solid(x,y,z,w,h,d,top,front,side){
 const project=(a,b,c)=>[x+a+c*.43,y-b+c*.33];
 const p=[project(0,0,z),project(w,0,z),project(w,0,z+d),project(0,0,z+d),
          project(0,h,z),project(w,h,z),project(w,h,z+d),project(0,h,z+d)];
 return [[4,5,6,7,top],[1,2,6,5,side],[3,2,6,7,front]].map(q=>
  '<polygon points="'+q.slice(0,4).map(i=>p[i].join(',')).join(' ')+'" fill="'+q[4]+'" stroke="#152027" stroke-width=".65"/>').join('');
}
function scanner(a){
 let s=moduleTitle('Ingest',severity(selected,'ingest'),196)+archRect(0,0,196,165,'transparent',0);
 s+=solid(3,107,0,155,8,62,'#58717a','#334752','#2b414a');
 for(let i=0;i<8;i++)s+=solid(10+i*18,99,0,6,4,58,'#91a6ac','#657982','#394e58');
 s+=solid(82,95,0,13,58,10,'#acbfc1','#789299','#51656d');
 s+=glyphFlow('M1 106L167 106',a.ing,40000,logSheet(-4,-8,15,18));
 s+=solid(82,96,47,13,58,10,'#bccaca','#718c92','#415760')+solid(82,42,0,13,10,58,'#bdcece','#8ca9a9','#526b70');
 if(a.ing>0)s+='<path d="M98 54v52l19 5V60Z" fill="#69edc3" opacity=".38"><animate attributeName="opacity" values=".15;.6;.15" dur="1.2s" repeatCount="indefinite"/></path>';
 // Fixed request bands indicate admission occupancy, independent of the writer count.
 const limit=a.reqMax,count=finite(limit)&&limit>0?Math.min(12,limit):12;
 let prev=0;for(let i=0;i<count;i++){
  const hi=limit<=12?i+1:Math.min(limit-count+i+1,Math.max(i+1,Math.round(limit**(i/(count-1)))));
  const active=finite(a.req)&&finite(limit)&&a.req>prev;prev=hi;
  s+=archRect(7+13*i,146,10,6,active?color(severity(selected,'ingest')):steel,1,'class="request-lane" data-used="'+active+'"');
 }
 s+=archText(7,173,'처리 중인 요청','ing-label')+archText(180,173,val(a.req,'건'),'ing-value','text-anchor="end"');
 s+=archText(7,195,'본문 메모리','ing-label')+archText(180,195,val(finite(a.body)?a.body/1048576:null,'MiB',2),'ing-value','text-anchor="end"');
 return archTarget('ingest','Ingest · 로그 검사',s);
}
function partitionRack(a){
 let s=moduleTitle('Kafka',severity(selected,'kafka'),284)+archRect(0,0,286,162,'transparent',0);
 const parts=queueParts(a);
 if(!parts.length)return archTarget('kafka','Kafka · 전체 소비 대기',s+queuePaint(a,10,36,255,98));
 const cols=Math.ceil(parts.length/4),width=Math.min(39,236/cols);
 parts.forEach(([id,v],i)=>{
  const row=Math.floor(i/cols),col=i%cols,x=5+col*width+row*8,y=41+row*33;
  let bin=solid(x,y,0,width-5,5,17,'#455964','#34434c','#263640');
  const layers=Math.min(6,Math.ceil(v/3000));
  for(let j=0;j<layers;j++)bin+=solid(x+3,y-5-j*4,1,width-11,3,13,'#f1c783','#c58943','#8c653b');
  s+='<g class="partition" role="button" tabindex="0" data-arch-part="'+id+'" aria-label="파티션 '+id+'"><title>P'+id+' · '+val(v,'건')+'</title>'+archRect(x,y-28,width-1,35,'transparent',1)+bin+'</g>';
 });
 return archTarget('kafka','Kafka · 파티션별 대기',s+archText(7,176,'oht.logs.v1 · 파티션별 대기','tiny'));
}
function writerBank(a){
 let s=moduleTitle('Store',severity(selected,'store'),205)+archRect(0,0,205,172,'transparent',0);
 const slots=Math.min(64,Math.max(0,Math.round(a.slots||0))),busy=finite(a.busy)?a.busy:null;
 if(!slots)return archTarget('store','Store',s+missing(100,90));
 for(let i=0;i<slots;i++){
  const y=8+(i+.5)*146/slots,h=Math.min(8,104/slots),on=busy!==null&&i<busy;
  const inp='M0 81H12L32 '+y+'H57',out='M143 '+y+'H163L190 81H204';
  s+=strokePath(inp,on?mint:'#40535d',1.3)+strokePath(out,on?mint:'#40535d',1.3);
  if(on){s+=glyphFlow(inp,a.kOut,60000,logSheet(-2,-3,7,7))+glyphFlow(out,a.stored,65000,logSheet(-2,-3,7,7));}
  s+='<g class="writer-slot" data-used="'+on+'">'+solid(58,y+2,0,78,h,13,on?color(severity(selected,'store')):'#536571',on?'#44796e':'#30404a','#26363e')+
    solid(124,y+1,1,8,h+1,5,on?'#cbffe9':'#647781','#52665e','#46524c')+'</g>';
 }
 return archTarget('store','Store · 병렬 writer',s+archText(4,176,busy===null?'점유 미수집':'묶어서 저장','tiny'));
}

