function mapCadence(rate,scale) {
  return finite(rate)&&rate>0 ? Math.min(3.8,Math.log1p(rate/scale)) : 0;
}
function mapRoute(path,rate,scale,risk,kind,offset=0) {
  const load=mapCadence(rate,scale);
  const ink=risk>=2?'#df8881':risk===1?'#d1ad74':'#89b7af';
  let track='<path d="'+path+'" fill="none" stroke="#40535e" stroke-width="1.4"/>';
  if(load){
    const count=load>=1.5?2:1, duration=5/(.7+load);
    for(let i=0;i<count;i++){
      const phase=duration*(i+.25+offset)/count;
      track+='<rect class="map-packet" x="-2.3" y="-.95" width="4.6" height="1.9" rx=".55" fill="'+ink+'"><animateMotion path="'+path+'" rotate="auto" dur="'+duration.toFixed(3)+'s" begin="-'+phase.toFixed(3)+'s" repeatCount="indefinite"/></rect>';
    }
  }
  return '<g class="map-route" data-kind="'+kind+'" aria-hidden="true">'+track+'</g>';
}
function machineActivity(n,a){
  const kind=n[0];
  const key={G:'genBytes',L:'lbBytes',S:'stored',D:'dbRate'}[kind];
  const scale={G:5000000,L:1600000,S:18000,D:36000}[kind];
  const load=mapCadence(a[key],scale);
  if(!load)return null;
  return {period:(3.5/(.65+load)).toFixed(2)+'s'};
}
function mainMachine(n,level,a){
  const activity=machineActivity(n,a);
  let machine=renderEquipment(n,level,activity);
  if(n==='LB'){
    const peers=a.peers||{}, known=['S1','S2'].every(peer=>finite(peers[peer])&&peers[peer]>=0);
    const total=known?peers.S1+peers.S2:0;
    const rows=['S1','S2'].map((peer,row)=>{
      const share=total>0?peers[peer]/total:0;
      const count=Math.round(share*8);
      const title=known?peer+' 배정 '+val(mb(peers[peer]),'Mb/s',1)+' · '+val(share*100,'%',1):'배정 비율 미수집';
      const cells=Array.from({length:8},(_,i)=>'<rect x="'+(15+i*5.4)+'" y="-3.7" width="4.2" height="3.8" rx=".55" fill="'+(i<count?'#8fc7ba':'#33434c')+'"/>').join('');
      return '<g class="peer-share" data-filled="'+count+'" transform="translate('+(row*68)+' 69)"><title>'+title+'</title><text y=".5" font-size="7" fill="#afc1c9">'+peer+'</text>'+(known?cells:'<text x="16" fill="#85949e" font-size="8">—</text>')+'</g>';
    });
    return machine+rows.join('');
  }
  if(n[0]!=='S')return machine;
  let writers='';
  if(Number.isInteger(a.slots)&&a.slots>0&&a.slots<=64&&finite(a.busy)){
    const step=62/a.slots;
    for(let i=0;i<a.slots;i++){
      writers+='<rect x="'+(68+i*step)+'" y="58" width="'+Math.max(.5,step*.78)+'" height="4" rx=".6" fill="'+(i<a.busy?color(signalPressure(a,'store')):'#344651')+'"/>';
    }
    writers='<g><title>Store · '+val(a.busy)+' / '+val(a.slots)+' 자리 사용 중</title>'+writers+'</g>';
  }
  return machine+'<g transform="translate(61,1) scale(.57,.85)">'+miniQueue(a)+'</g>'+writers;
}
