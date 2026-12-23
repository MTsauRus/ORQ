import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordedFrame;
import jdk.jfr.consumer.RecordingFile;

/** Reports only method names and numeric weights, never event payloads or log text.
 * Execution samples are not CPU seconds; allocation sample weights are not RSS.
 * Inclusive method counts overlap. The optional time window excludes boot and verification.
 */
class SummarizeJfr {
    public static void main(String[] args) throws Exception {
        Instant start = args.length > 1 ? Instant.parse(args[1]) : Instant.MIN;
        Instant end = args.length > 2 ? Instant.parse(args[2]) : Instant.MAX;
        Map<String, Map<String, Long>> groups = new HashMap<>();
        try (RecordingFile file = new RecordingFile(Path.of(args[0]))) {
            while (file.hasMoreEvents()) {
                RecordedEvent event = file.readEvent();
                if (event.getStartTime().isBefore(start) || event.getStartTime().isAfter(end)) continue;
                String type = event.getEventType().getName();
                boolean allocation = type.equals("jdk.ObjectAllocationSample");
                if (!allocation && !type.equals("jdk.ExecutionSample")) continue;
                long weight = allocation ? event.getLong("weight") : 1;
                String kind = allocation ? "allocation_sample_bytes" : "execution_samples";
                add(groups, "totals", kind, weight);
                if (event.getStackTrace() == null) continue;
                Set<String> seen = new HashSet<>();
                boolean first = true;
                for (RecordedFrame frame : event.getStackTrace().getFrames()) {
                    String method = frame.getMethod().getType().getName() + "." + frame.getMethod().getName();
                    if (first) { add(groups, kind + "_leaf", method, weight); first = false; }
                    if (seen.add(method)) add(groups, kind + "_inclusive", method, weight);
                }
            }
        }
        groups.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(group -> {
            group.getValue().entrySet().stream().sorted(Map.Entry.<String, Long>comparingByValue().reversed())
                .limit(35).forEach(row -> System.out.println(group.getKey() + "\t" + row.getKey() + "\t" + row.getValue()));
            if (group.getKey().endsWith("inclusive")) group.getValue().entrySet().stream()
                .filter(row -> row.getKey().startsWith("ssafy."))
                .sorted(Map.Entry.<String, Long>comparingByValue().reversed()).limit(40)
                .forEach(row -> System.out.println(group.getKey() + "_application\t" + row.getKey() + "\t" + row.getValue()));
        });
    }
    static void add(Map<String, Map<String, Long>> groups, String group, String key, long value) {
        groups.computeIfAbsent(group, ignored -> new HashMap<>()).merge(key, value, Long::sum);
    }
}
