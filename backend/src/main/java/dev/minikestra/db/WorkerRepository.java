package dev.minikestra.db;

import java.time.Instant;
import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class WorkerRepository {

    public record WorkerRow(
            String id,
            Instant lastHeartbeatAt,
            Instant startedAt,
            int concurrency,
            int runningTasks,
            boolean healthy
    ) {}

    private final JdbcTemplate jdbc;

    public WorkerRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void upsert(String id, int concurrency, int runningTasks) {
        jdbc.update(
                """
                INSERT INTO workers (id, last_heartbeat_at, started_at, concurrency, running_tasks)
                VALUES (?, now(), now(), ?, ?)
                ON CONFLICT (id) DO UPDATE
                SET last_heartbeat_at = now(),
                    concurrency = EXCLUDED.concurrency,
                    running_tasks = EXCLUDED.running_tasks
                """,
                id, concurrency, runningTasks);
    }

    public List<WorkerRow> list() {
        return jdbc.query(
                """
                SELECT id, last_heartbeat_at, started_at, concurrency, running_tasks,
                       last_heartbeat_at >= now() - interval '12 seconds' AS healthy
                FROM workers
                ORDER BY id
                """,
                (rs, rowNum) -> new WorkerRow(
                        rs.getString("id"),
                        SqlTime.instant(rs, "last_heartbeat_at"),
                        SqlTime.instant(rs, "started_at"),
                        rs.getInt("concurrency"),
                        rs.getInt("running_tasks"),
                        rs.getBoolean("healthy")));
    }
}
