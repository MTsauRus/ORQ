// Small process drawings use the same glyph for a log, envelope and batch across hosts.
function strokePath(d,col='#bcd4dc',width=2,fill='none'){
 return '<path d="'+d+'" fill="'+fill+'" stroke="'+col+'" stroke-width="'+width+'" stroke-linejoin="round" stroke-linecap="round"/>';
}
function logSheet(x,y,w=18,h=20,col=mint){
 return at(x,y,archRect(0,0,w,h,'#172d32',2,'stroke="'+col+'"')+strokePath('M3 5h'+(w-7)+' M3 9h'+Math.max(3,w-10),col,1.4));
}
function glyphFlow(d,rate,scale,glyph){
 if(!finite(rate)||rate<=0)return '';
 const load=Math.log1p(rate/scale),n=Math.min(12,Math.ceil(load*3)),dur=Math.max(.7,2.8/(1+load));
 let result='';
 for(let i=0;i<n;i++)result+='<g class="process-packet">'+glyph+'<animateMotion path="'+d+'" dur="'+dur+'s" begin="-'+(i+.3)*dur/n+'s" repeatCount="indefinite"/></g>';
 return result;
}
function envelope(x,y,size=1){
 return '<g transform="translate('+x+' '+y+') scale('+size+')">'+archRect(0,0,42,28,'#1b3939',3,'stroke="#90d8c4" stroke-width="2"')+strokePath('M1 2l20 15L41 2 M1 26l13-12m26 12L27 14','#90d8c4',1.6)+'</g>';
}
function ohtCar(){
 return strokePath('M3 9H66 M11 15H60','#718795',3)+
  '<g fill="#16242d" stroke="#a3c7cf" stroke-width="2"><circle cx="22" cy="15" r="4"/><circle cx="50" cy="15" r="4"/></g>'+
  strokePath('M17 21h36l5 10-6 10H22l-9-10z','#93cfc3',2,'#254c48')+strokePath('M26 42v10h19V42 M23 53h25v13H23z','#a7d5ca',2,'#21363c')+
  strokePath('M23 28h7m7 0h10',mint,3);
}
function generatorScene(a){
 const rate=a.gen,bytes=a.genBytes,avg=quotient(bytes,rate),w=finite(avg)?Math.max(9,Math.min(27,avg/12)):12;
 let s=at(2,3,ohtCar())+strokePath('M70 42h84','#32494e',1);
 for(let i=0;i<3;i++)s+=glyphFlow('M69 42 Q105 '+(26+i*16)+' 159 '+(15+i*25),finite(rate)?rate/3:null,16000,logSheet(-2,-4,w,12));
 return s+archText(8,91,'원문 로그','tiny')+archText(163,91,val(mb(bytes),'Mb/s',1),'micro','text-anchor="end"');
}
function fluentScene(a){
 let s=logSheet(7,38)+strokePath('M33 48h73','#43565b',1.5)+glyphFlow('M35 49H104',a.readLogs,35000,logSheet(-4,-5,12,12));
 s+=envelope(100,27,1.25);
 if(a.readLogs>0)s+=strokePath('M101 28l25 15 25-15','#c0ebdb',2).replace('/>','><animate attributeName="d" values="M101 28l25-13 25 13;M101 28l25 15 25-15;M101 28l25 15 25-15" dur="1.8s" repeatCount="indefinite"/></path>');
 const n=finite(a.chunks)?Math.min(8,Math.ceil(Math.log1p(a.chunks))):0;
 for(let i=0;i<n;i++)s+=archRect(103+i*6,70,4,7,gold,1);
 return s+archText(6,92,'원문 + 장비 ID','tiny')+archText(163,92,'청크','tiny','text-anchor="end"');
}
function gatewayScene(a){
 let s='';
 for(let i=0;i<5;i++){
  const y=11+i*12;
  s+=strokePath('M14 '+y+'h19L60 39H82',finite(a.conn)&&i<Math.ceil(Math.log1p(a.conn))?'#87c4d5':'#33434c',1.8)+archRect(5,y-3,9,6,'#284858',2);
 }
 s+=strokePath('M83 14v51m7-51v51','#98c4d6',4)+glyphFlow('M92 39H156',a.lbBytes,1500000,envelope(-4,-3,.27));
 return s+archText(6,88,'연결 '+val(a.conn,'개'),'tiny')+archText(165,88,'HTTP','tiny','text-anchor="end"');
}
function peerScene(a,name){
 const b=a.peers?.[name],wait=quotient(a.upTime?.[name],a.upCount?.[name]);
 return at(119,15,'<g fill="none" stroke="#9bc2ca" stroke-width="2">'+icons.S+'</g>')+
  strokePath('M9 21h100l-5-4m5 4-5 4','#78bce0')+glyphFlow('M10 20H107',b,900000,envelope(-4,-3,.23))+
  strokePath('M114 40H13l5-4m-5 4 5 4','#beabdf')+archText(8,62,'요청 '+val(mb(b),'Mb/s',1),'micro')+
  archText(8,76,'응답 '+val(finite(wait)?wait*1000:null,'ms',1),'micro');
}
function tableGrid(x,y,w,h){
 let s=archRect(x,y,w,h,'#193535',3,'stroke="#86bbad" stroke-width="2"');
 for(let i=1;i<4;i++)s+=strokePath('M'+x+' '+(y+i*h/4)+'h'+w,'#638e82',1);
 for(let i=1;i<3;i++)s+=strokePath('M'+(x+i*w/3)+' '+y+'v'+h,'#638e82',1);
 return s;
}
function insertScene(a){
 return logSheet(6,26,21,30)+glyphFlow('M32 41H91',a.dbRate,55000,logSheet(-4,-5,13,13))+tableGrid(91,13,67,55)+archText(7,90,'배치 → 테이블 행','tiny');
}
function partsScene(a){
 let s='';
 const n=finite(a.partMax)?Math.min(10,Math.ceil(Math.log2(1+a.partMax))):0;
 for(let i=0;i<n;i++)s+=at(14+i*2,60-i*5,strokePath('M0 0h67l11 5-8 6H0z','#95bcca',1.4,'#294451'));
 return s+archText(105,43,fmt(a.partMax),'tiny')+archText(103,59,'최대 조각','micro')+archText(9,91,'테이블 저장 조각','tiny');
}
function mergeScene(a,slots){
 let body=logSheet(9,10,17,18)+logSheet(9,37,17,18)+strokePath('M27 18h15l18 14h36 M27 45h15l18-13','#708c98')+
   glyphFlow('M56 33H97',a.mergeRows,90000,logSheet(-3,-4,11,13))+tableGrid(101,10,47,42);
 return body+'<g transform="translate(7 58) scale(.91 .43)">'+slots+'</g>'+archText(9,96,'조각 병합','tiny');
}
function compactBatch(rate){
 const nudge=rate>0?'<animateTransform attributeName="transform" type="scale" values="1 1;.45 1;.45 1;1 1" keyTimes="0;.5;.8;1" dur="1.6s" repeatCount="indefinite"/>':'';
 return '<g transform="translate(12 131)"><g>'+nudge+logSheet(0,0,14,18)+logSheet(8,3,14,18)+logSheet(16,6,14,18)+'</g></g>';
}
function resourceIcon(kind){
 const path=kind==='CPU'?'M7 7h14v14H7z M4 9h3m-3 5h3m-3 5h3m14-10h3m-3 5h3m-3 5h3M9 4v3m5-3v3m5-3v3M9 21v3m5-3v3m5-3v3 M11 11h6v6h-6z':'M2 8h24v12H2z M5 20v3m4-3v3m4-3v3m4-3v3m4-3v3 M5 11h5v5H5zm9 0h6v5h-6z';
 return '<svg aria-hidden="true" width="23" height="23" viewBox="0 0 28 28">'+strokePath(path,'#9fcad9',1.6)+'</svg>';
}

