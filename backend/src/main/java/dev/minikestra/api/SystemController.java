package dev.minikestra.api;

import dev.minikestra.config.AppProperties;
import dev.minikestra.db.WorkerRepository;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class SystemController {

    private final JdbcTemplate jdbc;
    private final AppProperties properties;
    private final WorkerRepository workers;

    public SystemController(JdbcTemplate jdbc, AppProperties properties, WorkerRepository workers) {
        this.jdbc = jdbc;
        this.properties = properties;
        this.workers = workers;
    }

    @GetMapping("/api/health")
    public Map<String, String> health() {
        jdbc.queryForObject("SELECT 1", Integer.class);
        return Map.of("status", "ok", "role", properties.role());
    }

    @GetMapping("/api/workers")
    public List<WorkerView> workers() {
        return workers.list().stream()
                .map(worker -> new WorkerView(
                        worker.id(),
                        worker.healthy(),
                        worker.concurrency(),
                        worker.runningTasks(),
                        worker.lastHeartbeatAt(),
                        worker.startedAt()))
                .toList();
    }

    public record WorkerView(
            String id,
            boolean healthy,
            int concurrency,
            int runningTasks,
            Instant lastHeartbeatAt,
            Instant startedAt
    ) {}
}
