"""Copy only backend sources into an isolated scratch build and add benchmark-only timers."""
import pathlib
import shutil
import subprocess
import difflib

ROOT = pathlib.Path(__file__).resolve().parents[2]
OUT = ROOT / 'data/scratch/INGEST-TUNING-1102'
BUILD = OUT / 'backend'
BUILD.mkdir(parents=True, exist_ok=True)
for name in ['src', 'gradle']:
    shutil.copytree(ROOT / 'backend' / name, BUILD / name, dirs_exist_ok=True)
for name in ['gradlew', 'settings.gradle', 'build.gradle']:
    shutil.copy2(ROOT / 'backend' / name, BUILD / name)
java = BUILD / 'src/main/java/ssafy/a508/logcollector/ingest'
diffs = []
def patch(name, edits):
    p = java / name
    old = p.read_text(encoding='utf-8')
    new = old
    for a,b in edits:
        if new.count(a) != 1:
            raise ValueError(f'{name}: expected one match: {a[:80]}')
        new = new.replace(a,b)
    p.write_text(new, encoding='utf-8')
    diffs.extend(difflib.unified_diff(old.splitlines(True),new.splitlines(True),fromfile=name,tofile=name+'.instrumented'))

patch('IngestController.java', [
    ('body = bodyReader.read(in, decoder, permit::ensure);',
     'long started = System.nanoTime();\n            try { body = bodyReader.read(in, decoder, permit::ensure); }\n            finally { BenchTiming.record("body_read_inflate", System.nanoTime() - started); }'),
    ('return new ValidatedRequest(envelopeReader.read(body.bytes()), body.wireBytes(), body.bytes().length);',
     'long started = System.nanoTime();\n        try { return new ValidatedRequest(envelopeReader.read(body.bytes()), body.wireBytes(), body.bytes().length); }\n        finally { BenchTiming.record("envelope_validate", System.nanoTime() - started); }')
])
patch('LogPublisher.java', [
    ('List<CompletableFuture<Void>> acks = new ArrayList<>();',
     'List<CompletableFuture<Void>> acks = new ArrayList<>();\n        long parse = 0, encode = 0, send = 0, wait = 0, started;'),
    ('for (LogEvent e : events) {',
     'java.util.Iterator<LogEvent> iterator = events.iterator();\n            while (iterator.hasNext()) {\n                started = System.nanoTime();\n                LogEvent e = iterator.next();\n                parse += System.nanoTime() - started;'),
    ('acks.add(kafka.send(topic, e.deviceId(), mapper.writeValueAsString(e)).thenApply(result -> null));',
     'started = System.nanoTime();\n                String encoded = mapper.writeValueAsString(e);\n                encode += System.nanoTime() - started;\n                started = System.nanoTime();\n                acks.add(kafka.send(topic, e.deviceId(), encoded).thenApply(result -> null));\n                send += System.nanoTime() - started;'),
    ('CompletableFuture.allOf(acks.toArray(CompletableFuture[]::new))\n                    .get(timeout.toMillis(), TimeUnit.MILLISECONDS);',
     'started = System.nanoTime();\n            try { CompletableFuture.allOf(acks.toArray(CompletableFuture[]::new))\n                    .get(timeout.toMillis(), TimeUnit.MILLISECONDS); }\n            finally { wait = System.nanoTime() - started; }'),
    ('throw new PublishFailedException("Kafka send failed: " + describe(e));\n        }',
     'throw new PublishFailedException("Kafka send failed: " + describe(e));\n        } finally {\n            BenchTiming.record("event_parse", parse);\n            BenchTiming.record("event_encode", encode);\n            BenchTiming.record("producer_send", send);\n            BenchTiming.record("ack_wait", wait);\n        }')
])
patch('AdmissionLimiter.java', [
    ('throw new IngestBusyException("too many concurrent ingest requests',
     'io.micrometer.core.instrument.Metrics.counter("bench.ingest.busy", "reason", "requests").increment();\n            throw new IngestBusyException("too many concurrent ingest requests'),
    ('throw new IngestBusyException("ingest in-flight bytes over limit',
     'io.micrometer.core.instrument.Metrics.counter("bench.ingest.busy", "reason", "bytes").increment();\n                throw new IngestBusyException("ingest in-flight bytes over limit')
])
(java / 'BenchTiming.java').write_text('''package ssafy.a508.logcollector.ingest;
final class BenchTiming {
    static void record(String phase, long nanos) {
        io.micrometer.core.instrument.Metrics.timer("bench.ingest.phase", "phase", phase)
            .record(nanos, java.util.concurrent.TimeUnit.NANOSECONDS);
    }
}
''', encoding='utf-8')
(OUT / 'instrumentation.diff').write_text(''.join(diffs), encoding='utf-8')
(OUT / 'source-revision.txt').write_text(subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True),encoding='utf-8')
(BUILD / 'Dockerfile').write_text('''FROM eclipse-temurin:25-jdk AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/root/.gradle sed -i 's/\\r$//' gradlew && chmod +x gradlew && ./gradlew --no-daemon bootJar test
FROM eclipse-temurin:25-jdk
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /src/build/libs/*-SNAPSHOT.jar /app/app.jar
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
''',encoding='utf-8')
print(BUILD)
