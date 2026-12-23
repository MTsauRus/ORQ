// Shared geometry for the offline viewer and the editable glTF scene. Y is up, +Z is the front.
const equipmentPalette = {shell:'#90a5ae',dark:'#354751',black:'#16252e',metal:'#bac7c9',glass:'#355965',lamp:'#6be4bc',warm:'#e0ad67',panel:'#738c96'};
function buildEquipment(kind){
 const faces=[];
 let part='';
 function face(material,vertices){faces.push({material,vertices,part});}
 function box(x,y,z,w,h,d,material){
  const p=[];
  for(const k of [-1,1])for(const j of [-1,1])for(const i of [-1,1])p.push([x+i*w/2,y+j*h/2,z+k*d/2]);
  for(const q of [[0,2,3,1],[4,5,7,6],[0,4,6,2],[1,3,7,5],[2,6,7,3],[0,1,5,4]])face(material,q.map(i=>p[i]));
 }
 function drum(x,y,z,r,h,material,axis='y',count=32){
  const ring=t=>Array.from({length:count},(_,i)=>{
   const a=-i*2*Math.PI/count,u=r*Math.cos(a),v=r*Math.sin(a);
   return axis==='z'?[x+u,y-v,z+t]:[x+u,y+t,z+v];
  });
  const lo=ring(-h/2),hi=ring(h/2);
  face(material,hi);face(material,[...lo].reverse());
  for(let i=0;i<count;i++){const j=(i+1)%count;face(material,[lo[i],lo[j],hi[j],hi[i]]);}
 }
 if(kind==='G'){
  // Overhead I beam, roller bogie, suspended hoist and ribbed wafer carrier.
  box(0,1.97,0,3.2,.09,.35,'metal');box(0,1.86,0,3.2,.16,.09,'dark');box(0,1.75,0,3.2,.08,.39,'metal');
  part='carriage';
  for(const x of [-.62,.62]){for(const z of [-.22,.22])drum(x,1.76,z,.15,.13,'black','z',14);box(x,1.55,0,.16,.32,.55,'dark');}
  box(0,1.31,0,1.93,.48,.86,'shell');box(0,1.35,.44,1.37,.16,.04,'glass');
  for(const x of [-.64,.64])box(x,.85,0,.09,.48,.17,'metal');
  box(0,.65,0,1.53,.1,.86,'dark');box(0,.37,0,1.23,.51,.76,'metal');
  for(let i=0;i<7;i++)box(-.48+i*.16,.38,.394,.045,.39,.035,'panel');
  box(.76,1.34,.45,.13,.12,.04,'lamp');
 }else if(kind==='L'){
  // Two network appliances with front-facing Ethernet ports, rack ears and physical uplinks.
  for(const y of [.47,.99]){
   box(0,y,0,2.66,.40,1.36,'shell');box(0,y,.696,2.49,.32,.06,'dark');
   for(let i=0;i<8;i++){const x=-.99+i*.266;box(x,y+.015,.745,.202,.151,.08,'black');part='port'+i;box(x,y+.024,.792,.143,.07,.018,'lamp');part='';}
   for(const x of [-1.38,1.38])box(x,y,.53,.13,.34,.13,'metal');
  }
  for(let i=0;i<11;i++)box(-.9+i*.17,1.198,-.13,.055,.015,.57,'dark');
  for(const x of [-1,1])box(x,.19,0,.22,.16,.86,'black');
 }else if(kind==='S'){
  box(0,1.01,0,1.36,1.86,.99,'shell');box(0,1,.51,1.22,1.70,.055,'black');
  for(let i=0;i<6;i++){
   const y=.32+i*.27;box(0,y,.56,1.11,.211,.09,'dark');
   part='bay'+i;box(-.11,y,.617,.72,.096,.035,'glass');box(.40,y,.622,.074,.062,.04,'lamp');part='';
   for(const x of [-.49,.49])box(x,y,.62,.04,.13,.04,'metal');
  }
  box(0,.08,0,1.46,.12,1.06,'dark');
 }else{
  // Three separate disk housings on a storage spindle with recessed seams.
  drum(0,.15,0,.93,.18,'dark');
  for(let i=0;i<3;i++){const y=.43+i*.52;drum(0,y,0,.94,.43,'shell');drum(0,y+.23,0,.86,.055,'black');}
  drum(0,1.74,0,.94,.12,'metal');drum(0,1.81,0,.74,.025,'panel');drum(0,1.83,0,.24,.035,'dark');
  for(let i=0;i<16;i++){
   const a=i*Math.PI/8,b=a+.21;
   const pt=(r,t)=>[r*Math.cos(t),1.849,r*Math.sin(t)];
   part='sector'+i;face('glass',[pt(.37,a),pt(.37,b),pt(.68,b),pt(.68,a)]);part='';
  }
 }
 return faces;
}
const equipmentMeshes=Object.fromEntries(['G','L','S','D'].map(kind=>[kind,buildEquipment(kind)]));
let equipmentAngle=.48;
function renderEquipment(n,level=severity(n),activity=null){
 const kind=n[0],yaw=equipmentAngle,pitch=.36;
 const c=Math.cos(yaw),s=Math.sin(yaw),cp=Math.cos(pitch),sp=Math.sin(pitch);
 const scale={G:32,L:34,S:32,D:32}[kind];
 const tint={0:'#589d8d',1:'#c38e46',2:'#d85056'}[level]||'#87929a';
 const shading=(hex,k)=>'#'+[1,3,5].map(i=>Math.min(255,Math.round(parseInt(hex.slice(i,i+2),16)*k)).toString(16).padStart(2,'0')).join('');
 const visible=[];
 for(const {vertices,material,part} of equipmentMeshes[kind]){
  const points=vertices.map(([x,y,z])=>{
   const depth=x*s+z*c;
   return [(x*c-z*s)*scale,(-y*cp+depth*sp)*scale,y*sp+depth*cp];
  });
  const [a,b,d]=points,area=(b[0]-a[0])*(d[1]-a[1])-(b[1]-a[1])*(d[0]-a[0]);
  if(area>=-0.00001)continue;
  const u=vertices[1].map((v,i)=>v-vertices[0][i]),v=vertices[2].map((v,i)=>v-vertices[0][i]);
  const normal=[u[1]*v[2]-u[2]*v[1],u[2]*v[0]-u[0]*v[2],u[0]*v[1]-u[1]*v[0]];
  const light=.72+.31*Math.max(0,(-normal[0]*.35+normal[1]*.84+normal[2]*.42)/Math.hypot(...normal));
  const fill=shading(material==='shell'?tint:equipmentPalette[material],light);
  visible.push({part,z:points.reduce((m,p)=>m+p[2],0)/points.length,path:'<polygon points="'+points.map(p=>p[0].toFixed(2)+','+p[1].toFixed(2)).join(' ')+'" fill="'+fill+'" stroke="'+fill+'" stroke-width=".24"></polygon>'});
 }
 visible.sort((a,b)=>a.z-b.z);
 let body=visible.map(f=>f.path).join('');
 if(activity&&kind==='G'){
  const dx=(3*c).toFixed(2),dy=(3*s*sp).toFixed(2);
  const travel='<animateTransform attributeName="transform" type="translate" values="'+(-dx)+' '+(-dy)+';'+dx+' '+dy+';'+(-dx)+' '+(-dy)+'" dur="'+(parseFloat(activity.period)*2.4).toFixed(2)+'s" repeatCount="indefinite"/>';
  body=visible.filter(f=>!f.part).map(f=>f.path).join('')+'<g>'+travel+visible.filter(f=>f.part).map(f=>f.path).join('')+'</g>';
 }
 return '<g class="equipment-model" transform="translate(' + (kind==='S'?42:66) + ',60)"><ellipse cy="3" rx="41" ry="7" fill="#080e13"/>'+body+'</g>';
}
function hostShape(n){
 const a=frame()[n],server=n.startsWith('S');
 const base='<rect class="model-hit" x="0" y="-16" width="134" height="118" fill="transparent"/>';
 const title=archText(0,-4,deviceName(n),'model-name')+archText(130,-4,['정상','주의','위험'][severity(n)]||'미수집','model-state','text-anchor="end" fill="'+color(severity(n))+'"');
 return base+title+mainMachine(n,severity(n),a);
}

