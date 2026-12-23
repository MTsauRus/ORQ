for(const [id,step] of [['modelLeft',-.40],['modelRight',.40],['modelReset',0]]){
 $(id).onclick=()=>{equipmentAngle=step?equipmentAngle+step:.48;draw()};
}
// All queries use the Grafana session and its provisioned Prometheus datasource.
const grafanaBase=new URL('../../api/datasources/proxy/uid/oht-prometheus',location.href).href;
const layout=new URLSearchParams(location.search).get('layout');
$('placement').value=['auto','two','six'].includes(layout)?layout:'six';
liveFrame=buildLiveFrame(Object.create(null),[]);
lastLiveStatus='실시간 표본 조회 중';
$('liveInfo').textContent=lastLiveStatus;
applyRoute();
poll(grafanaBase);
