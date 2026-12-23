from pathlib import Path
import shutil, subprocess, json
from paths import ROOT, OUT
OUT.mkdir(parents=True, exist_ok=True)
B=OUT/'backend'
B.mkdir(exist_ok=True)
for n in ['src','gradle']: shutil.copytree(ROOT/'backend'/n,B/n,dirs_exist_ok=True)
for n in ['gradlew','settings.gradle','build.gradle']: shutil.copy2(ROOT/'backend'/n,B/n)
(OUT/'revision.txt').write_text(subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True))
(B/'src/main/java/ssafy/a508/logcollector/BenchControl.java').write_text('''package ssafy.a508.logcollector;
import java.util.*;
import javax.management.*;
import javax.management.remote.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.beans.factory.ObjectProvider;
@RestController
public class BenchControl {
 private final ObjectProvider<KafkaListenerEndpointRegistry> registry;
 public BenchControl(ObjectProvider<KafkaListenerEndpointRegistry> r) {registry=r;}
 @PostMapping("/bench/start") public Map<String,Object> start(){
  var c=registry.getObject().getListenerContainer("oht-store");c.start();return Map.of("running",c.isRunning());
 }
 @PostMapping("/bench/stop") public Map<String,Object> stop(){
  var c=registry.getObject().getListenerContainer("oht-store");c.stop();return Map.of("running",c.isRunning());
 }
 @GetMapping("/bench/broker") public Map<String,Object> broker() throws Exception {
  Map<String,Object> out=new TreeMap<>();
  try(var j=JMXConnectorFactory.connect(new JMXServiceURL("service:jmx:rmi:///jndi/rmi://kafka:9999/jmxrmi"))){
   var m=j.getMBeanServerConnection();
   for(String domain:List.of("kafka.server","kafka.network")){
    for(var name:m.queryNames(new ObjectName(domain+":*"),null)){
     String n=name.toString();
     if(!(n.contains("IdlePercent")||n.contains("RequestQueueSize")||n.contains("RequestQueueTimeMs")||n.contains("LocalTimeMs")||n.contains("TotalTimeMs")||n.contains("UnderReplicatedPartitions")))continue;
     if(n.contains("request=")&&!(n.contains("request=Produce")||n.contains("request=FetchConsumer")))continue;
     Map<String,Object> a=new TreeMap<>();
     for(var i:m.getMBeanInfo(name).getAttributes()) if(i.isReadable())try{Object v=m.getAttribute(name,i.getName());if(v instanceof Number)a.put(i.getName(),v);}catch(Exception ignored){}
     out.put(n,a);
    }
   }
  }return out;
 }
}
''',encoding='utf-8')
(B/'Dockerfile').write_text('''FROM eclipse-temurin:25-jdk AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/root/.gradle sed -i 's/\\r$//' gradlew && chmod +x gradlew && ./gradlew --no-daemon bootJar test
FROM eclipse-temurin:25-jdk
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /src/build/libs/*-SNAPSHOT.jar /app/app.jar
ENTRYPOINT ["java","-jar","/app/app.jar"]
''')
print(B)
