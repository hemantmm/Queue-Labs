package dev.minikestra.db;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class LogRepository {

    public record LogRow(long id, UUID taskRunId, String stream, String message, Instant createdAt) {}

    private final JdbcTemplate jdbc;

    public LogRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void append(UUID executionId, UUID taskRunId, String stream, String message) {
        String text = message == null ? "" : message;
        if (text.length() > 4000) {
            text = text.substring(0, 4000) + "…";
        }
        jdbc.update(
                """
                INSERT INTO task_logs (execution_id, task_run_id, stream, message)
                VALUES (?, ?, ?, ?)
                """,
                executionId, taskRunId, stream, text);
    }

    public List<LogRow> listForExecution(UUID executionId) {
        return jdbc.query(
                """
                SELECT id, task_run_id, stream, message, created_at
                FROM task_logs
                WHERE execution_id = ?
                ORDER BY id
                LIMIT 2000
                """,
                (rs, rowNum) -> new LogRow(
                        rs.getLong("id"),
                        rs.getObject("task_run_id", UUID.class),
                        rs.getString("stream"),
                        rs.getString("message"),
                        SqlTime.instant(rs, "created_at")),
                executionId);
    }
}
