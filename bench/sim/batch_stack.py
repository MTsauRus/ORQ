"""Fresh, loopback-only QA-910 stack for batch comparisons. Generated logs stay in data/."""
from pathlib import Path


def compose_config(root: Path, project: str, batch_size: int, runtime_image: str):
    scratch=root/'data/scratch/QA-910/batches'/project
    for path in (scratch/'runs',scratch/'clickhouse-log'):
        path.mkdir(parents=True,exist_ok=True)
    mount=lambda path,target,ro=False: {'type':'bind','source':str(root/path),'target':target,'read_only':ro}
    ch='clickhouse/clickhouse-server:26.8.34.13'
    # Loopback-only test credentials, matching the repository's public local development defaults.
    auth={'CLICKHOUSE_USER':'oht','CLICKHOUSE_PASSWORD':'oht_local_dev'}
    services={
     'clickhouse': {'image':ch,'environment':{**auth,'CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT':'0'},
     'ports':['127.0.0.1:19423:8123'],'mem_limit':'2g',
     'volumes':['clickhouse-data:/var/lib/clickhouse',mount(scratch/'clickhouse-log','/var/log/clickhouse-server'),
                mount('infra/clickhouse/config.d/logging.xml','/etc/clickhouse-server/config.d/zz-oht-logging.xml',True)],
     'healthcheck':{'test':['CMD-SHELL','wget -q -O - http://127.0.0.1:8123/ping | grep -q Ok'],'interval':'3s','timeout':'5s','retries':30}},
     'schema': {'image':ch,'entrypoint':['/bin/sh','/migrations/migrate.sh'],
     'environment':{**auth,'CLICKHOUSE_HOST':'clickhouse'},
     'volumes':[mount('infra/clickhouse/migrate.sh','/migrations/migrate.sh',True),mount('infra/clickhouse/init','/migrations/sql',True),
                mount('infra/clickhouse/validate-baseline.sql','/migrations/validate-baseline.sql',True)],
     'depends_on':{'clickhouse':{'condition':'service_healthy'}}},
     'kafka': {'image':'apache/kafka:4.3.1','mem_limit':'1g','volumes':['kafka-data:/var/lib/kafka/data'],
     'environment':{'CLUSTER_ID':'c3RvNDAxLWxvY2FsLWRldg','KAFKA_NODE_ID':'1','KAFKA_PROCESS_ROLES':'broker,controller',
     'KAFKA_CONTROLLER_QUORUM_VOTERS':'1@kafka:9093','KAFKA_LISTENERS':'INTERNAL://:9092,CONTROLLER://:9093',
     'KAFKA_ADVERTISED_LISTENERS':'INTERNAL://kafka:9092','KAFKA_LISTENER_SECURITY_PROTOCOL_MAP':'INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT',
     'KAFKA_CONTROLLER_LISTENER_NAMES':'CONTROLLER','KAFKA_INTER_BROKER_LISTENER_NAME':'INTERNAL',
     'KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR':'1','KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR':'1',
     'KAFKA_TRANSACTION_STATE_LOG_MIN_ISR':'1','KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS':'0','KAFKA_AUTO_CREATE_TOPICS_ENABLE':'false',
     'KAFKA_LOG_DIRS':'/var/lib/kafka/data','KAFKA_HEAP_OPTS':'-Xms256m -Xmx512m'},
     'healthcheck':{'test':['CMD-SHELL','/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 >/dev/null 2>&1'],
     'interval':'5s','timeout':'10s','retries':30,'start_period':'15s'}},
     'backend': {'image':runtime_image,'mem_limit':'1g','ports':['127.0.0.1:19080:8080'],
     'volumes':[mount('backend/build/libs/backend-0.0.1-SNAPSHOT.jar','/app/app.jar',True)],
     'environment':{'SPRING_PROFILES_ACTIVE':'all','SPRING_KAFKA_BOOTSTRAP_SERVERS':'kafka:9092',
     'OHT_STORE_CLICKHOUSE_URL':'http://clickhouse:8123','OHT_STORE_CLICKHOUSE_USER':'oht',
     'OHT_STORE_CLICKHOUSE_PASSWORD':'oht_local_dev','OHT_INGEST_SOURCE_ROOT':'/logs','JAVA_TOOL_OPTIONS':'-Xms256m -Xmx768m','SPRING_KAFKA_CONSUMER_MAX_POLL_RECORDS':str(batch_size)},
     'depends_on':{'schema':{'condition':'service_completed_successfully'},'kafka':{'condition':'service_healthy'}},
     'healthcheck':{'test':['CMD-SHELL','curl -fsS http://127.0.0.1:8080/actuator/health/readiness >/dev/null'],
     'interval':'5s','timeout':'5s','retries':30,'start_period':'20s'}},
     'agent': {'image':'cr.fluentbit.io/fluent/fluent-bit:5.2.0','mem_limit':'128m','ports':['127.0.0.1:19020:2020'],
     'environment':{'OHT_DEVICE_ID':'OHT-0001','OHT_INGEST_HOST':'backend','OHT_INGEST_PORT':'8080',
     'OHT_AGENT_LOG_LEVEL':'info','OHT_AGENT_COMPRESS':'gzip'},
     'volumes':[mount(scratch/'runs','/logs',True),mount('agent/fluent-bit/fluent-bit.conf','/fluent-bit/etc/fluent-bit.conf',True),
                'agent-db:/fluent-bit/db','agent-buffer:/fluent-bit/buffer'],
     'logging':{'driver':'none'},'depends_on':{'backend':{'condition':'service_healthy'}}}
    }
    return {'name': project, 'services': services, 'volumes': {name: {} for name in ['clickhouse-data', 'kafka-data', 'agent-db', 'agent-buffer']}}
