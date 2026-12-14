package dev.minikestra.worker;

import dev.minikestra.db.Json;
import dev.minikestra.db.LogRepository;
import dev.minikestra.domain.StoredTask;
import dev.minikestra.domain.TemplateException;
import dev.minikestra.domain.TemplateRenderer;
import dev.minikestra.error.TaskFailedException;
import dev.minikestra.execution.ClaimedTask;
import dev.minikestra.execution.ExecutionService;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class TaskRunner {

    private static final Logger log = LoggerFactory.getLogger(TaskRunner.class);
    private static final int MAX_LOG_LINES = 500;
    private static final int MAX_OUTPUT_CHARS = 16_384;

    private final ExecutionService executions;
    private final LogRepository logs;
    private final Json json;
    private final TemplateRenderer templates;
    private final HttpClient httpClient;

    public TaskRunner(
            ExecutionService executions,
            LogRepository logs,
            Json json,
            TemplateRenderer templates,
            HttpClient httpClient
    ) {
        this.executions = executions;
        this.logs = logs;
        this.json = json;
        this.templates = templates;
        this.httpClient = httpClient;
    }

    public void run(ClaimedTask task) {
        StoredTask spec;
        try {
            spec = json.read(task.specJson(), StoredTask.class);
        } catch (RuntimeException exception) {
            executions.fail(task, "invalid task spec: " + exception.getMessage(), false);
            return;
        }
        try {
            Map<String, Object> outputs = execute(task, spec);
            executions.succeed(task, outputs);
        } catch (TaskFailedException exception) {
            executions.fail(task, exception.getMessage(), exception.retryable());
        } catch (TemplateException exception) {
            executions.fail(task, exception.getMessage(), false);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            executions.fail(task, "interrupted", true);
        } catch (RuntimeException exception) {
            log.warn("task {} failed unexpectedly", task.taskId(), exception);
            String message = exception.getMessage() == null ? exception.getClass().getSimpleName() : exception.getMessage();
            executions.fail(task, message, true);
        }
    }

    private Map<String, Object> execute(ClaimedTask task, StoredTask spec) throws TaskFailedException, InterruptedException {
        var detail = executions.get(task.executionId());
        Map<String, Map<String, Object>> completed = new LinkedHashMap<>();
        for (var other : detail.tasks()) {
            if (other.outputs() != null && !other.outputs().isEmpty()) {
                completed.put(other.taskId(), other.outputs());
            }
        }
        Map<String, Object> inputs = detail.inputs();
        return switch (spec.type()) {
            case "log" -> runLog(task, spec, inputs, completed);
            case "delay" -> runDelay(task, spec);
            case "shell" -> runShell(task, spec, inputs, completed);
            case "http" -> runHttp(task, spec, inputs, completed);
            default -> throw new TaskFailedException("unknown task type '" + spec.type() + "'", false);
        };
    }

    private Map<String, Object> runLog(
            ClaimedTask task,
            StoredTask spec,
            Map<String, Object> inputs,
            Map<String, Map<String, Object>> completed
    ) {
        String message = templates.render(spec.message(), inputs, completed);
        logs.append(task.executionId(), task.id(), "STDOUT", message);
        return Map.of("output", message);
    }

    private Map<String, Object> runDelay(ClaimedTask task, StoredTask spec) throws InterruptedException {
        long millis = spec.durationMs() == null ? spec.timeoutMs() : spec.durationMs();
        logs.append(task.executionId(), task.id(), "SYSTEM", "sleeping " + millis + "ms");
        Thread.sleep(millis);
        return Map.of("output", "slept " + millis + "ms");
    }

    private Map<String, Object> runShell(
            ClaimedTask task,
            StoredTask spec,
            Map<String, Object> inputs,
            Map<String, Map<String, Object>> completed
    ) throws TaskFailedException, InterruptedException {
        String command = templates.render(spec.command(), inputs, completed);
        logs.append(task.executionId(), task.id(), "SYSTEM", "sh -c " + command);
        Process process = null;
        try {
            process = new ProcessBuilder("sh", "-c", command)
                    .redirectErrorStream(false)
                    .start();
            StringBuilder stdout = new StringBuilder();
            AtomicInteger lines = new AtomicInteger();
            Thread outThread = pump(process.getInputStream(), "STDOUT", task, stdout, lines, true);
            Thread errThread = pump(process.getErrorStream(), "STDERR", task, stdout, lines, false);
            boolean finished;
            try {
                finished = process.waitFor(Math.max(1, spec.timeoutMs()), java.util.concurrent.TimeUnit.MILLISECONDS);
            } catch (InterruptedException interrupted) {
                process.destroyForcibly();
                throw interrupted;
            }
            if (!finished) {
                process.destroyForcibly();
                throw new TaskFailedException("timed out after " + spec.timeoutMs() + "ms", true);
            }
            outThread.join(2000);
            errThread.join(2000);
            if (lines.get() > MAX_LOG_LINES) {
                logs.append(task.executionId(), task.id(), "SYSTEM", "further output truncated");
            }
            int exit = process.exitValue();
            if (exit != 0) {
                throw new TaskFailedException("exit code " + exit, true);
            }
            return Map.of("output", cap(stdout.toString()));
        } catch (IOException exception) {
            throw new TaskFailedException("could not start command: " + exception.getMessage(), true, exception);
        } finally {
            if (process != null && process.isAlive()) {
                process.destroyForcibly();
            }
        }
    }

    private Thread pump(
            InputStream stream,
            String name,
            ClaimedTask task,
            StringBuilder capture,
            AtomicInteger lines,
            boolean captureOutput
    ) {
        Thread thread = Thread.ofPlatform().daemon(true).name("log-" + name.toLowerCase()).unstarted(() -> {
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    int count = lines.incrementAndGet();
                    if (count <= MAX_LOG_LINES) {
                        logs.append(task.executionId(), task.id(), name, line);
                    }
                    if (captureOutput) {
                        synchronized (capture) {
                            if (capture.length() < MAX_OUTPUT_CHARS) {
                                if (!capture.isEmpty()) {
                                    capture.append('\n');
                                }
                                capture.append(line);
                            }
                        }
                    }
                }
            } catch (IOException exception) {
                logs.append(task.executionId(), task.id(), "SYSTEM", "failed to read " + name + ": " + exception.getMessage());
            }
        });
        thread.start();
        return thread;
    }

    private Map<String, Object> runHttp(
            ClaimedTask task,
            StoredTask spec,
            Map<String, Object> inputs,
            Map<String, Map<String, Object>> completed
    ) throws TaskFailedException, InterruptedException {
        String url = templates.render(spec.url(), inputs, completed);
        URI uri;
        try {
            uri = URI.create(url);
        } catch (IllegalArgumentException exception) {
            throw new TaskFailedException("invalid url '" + url + "'", false);
        }
        String scheme = uri.getScheme();
        if (scheme == null || !(scheme.equalsIgnoreCase("http") || scheme.equalsIgnoreCase("https"))) {
            throw new TaskFailedException("only http and https URLs are allowed", false);
        }
        String method = spec.method() == null ? "GET" : spec.method();
        String body = templates.render(spec.body(), inputs, completed);
        HttpRequest.BodyPublisher publisher = body == null || method.equals("GET") || method.equals("HEAD")
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body);
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(uri)
                .timeout(Duration.ofMillis(Math.max(1, spec.timeoutMs())))
                .method(method, publisher);
        if (spec.headers() != null) {
            for (var header : spec.headers().entrySet()) {
                String name = templates.render(header.getKey(), inputs, completed);
                String value = templates.render(header.getValue(), inputs, completed);
                try {
                    builder.header(name, value);
                } catch (IllegalArgumentException exception) {
                    throw new TaskFailedException("illegal header '" + name + "'", false);
                }
            }
        }
        logs.append(task.executionId(), task.id(), "SYSTEM", method + " " + url);
        HttpResponse<String> response;
        try {
            response = httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString());
        } catch (IOException exception) {
            throw new TaskFailedException("request failed: " + exception.getMessage(), true, exception);
        }
        String responseBody = cap(response.body() == null ? "" : response.body());
        int status = response.statusCode();
        logs.append(task.executionId(), task.id(), "SYSTEM", "HTTP " + status);
        if (status >= 400) {
            boolean retryable = status >= 500 || status == 408 || status == 429;
            throw new TaskFailedException("HTTP " + status + " from " + url, retryable);
        }
        Map<String, Object> outputs = new LinkedHashMap<>();
        outputs.put("output", responseBody);
        outputs.put("body", responseBody);
        outputs.put("statusCode", status);
        return outputs;
    }

    private static String cap(String value) {
        if (value.length() <= MAX_OUTPUT_CHARS) {
            return value;
        }
        return value.substring(0, MAX_OUTPUT_CHARS);
    }
}
