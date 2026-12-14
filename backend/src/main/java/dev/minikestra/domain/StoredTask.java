package dev.minikestra.domain;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/** JSON shape copied onto each task run so a worker can execute it without re-reading the workflow. */
public record StoredTask(
        String id,
        String type,
        List<String> dependsOn,
        long timeoutMs,
        StoredRetry retry,
        String message,
        Long durationMs,
        String command,
        String method,
        String url,
        Map<String, String> headers,
        String body
) {

    public record StoredRetry(int maxAttempts, long delayMs, double multiplier, long maxDelayMs) {}

    public static StoredTask from(TaskDefinition task) {
        StoredRetry retry = new StoredRetry(
                task.retry().maxAttempts(),
                task.retry().delay().toMillis(),
                task.retry().multiplier(),
                task.retry().maxDelay().toMillis());
        return switch (task) {
            case LogTask log -> new StoredTask(
                    task.id(), "log", task.dependsOn(), task.timeout().toMillis(), retry,
                    log.message(), null, null, null, null, Map.of(), null);
            case DelayTask delay -> new StoredTask(
                    task.id(), "delay", task.dependsOn(), task.timeout().toMillis(), retry,
                    null, delay.duration().toMillis(), null, null, null, Map.of(), null);
            case ShellTask shell -> new StoredTask(
                    task.id(), "shell", task.dependsOn(), task.timeout().toMillis(), retry,
                    null, null, shell.command(), null, null, Map.of(), null);
            case HttpTask http -> new StoredTask(
                    task.id(), "http", task.dependsOn(), task.timeout().toMillis(), retry,
                    null, null, null, http.method(), http.url(),
                    http.headers() == null ? Map.of() : http.headers(), http.body());
        };
    }

    public RetrySpec retrySpec() {
        StoredRetry spec = retry == null
                ? new StoredRetry(1, 1000, 2.0, 60_000)
                : retry;
        return new RetrySpec(
                spec.maxAttempts(),
                Duration.ofMillis(spec.delayMs()),
                spec.multiplier(),
                Duration.ofMillis(spec.maxDelayMs()));
    }
}
