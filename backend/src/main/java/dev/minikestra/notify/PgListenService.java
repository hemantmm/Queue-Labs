package dev.minikestra.notify;

import com.zaxxer.hikari.HikariDataSource;
import dev.minikestra.config.AppProperties;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * Dedicated connection (not a pooled one) blocked on {@code LISTEN minikestra}.
 * Workers and the API are separate processes, so in-memory events would never reach the dashboard.
 */
@Component
public class PgListenService implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(PgListenService.class);

    private final AppProperties properties;
    private final SseHub hub;
    private final DataSource dataSource;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private volatile Thread thread;

    public PgListenService(AppProperties properties, SseHub hub, DataSource dataSource) {
        this.properties = properties;
        this.hub = hub;
        this.dataSource = dataSource;
    }

    @Override
    public void start() {
        if (!properties.runsApiServices() || !running.compareAndSet(false, true)) {
            return;
        }
        thread = Thread.ofPlatform().daemon(true).name("pg-listen").start(this::loop);
    }

    private void loop() {
        final HikariDataSource hikari;
        try {
            hikari = dataSource instanceof HikariDataSource existing
                    ? existing
                    : dataSource.unwrap(HikariDataSource.class);
        } catch (SQLException exception) {
            log.error("cannot resolve the database for LISTEN", exception);
            return;
        }
        while (running.get()) {
            // A raw connection, not a pooled one. LISTEN has to sit on a socket the pool will not recycle.
            try (Connection connection = DriverManager.getConnection(
                    hikari.getJdbcUrl(), hikari.getUsername(), hikari.getPassword())) {
                connection.setAutoCommit(true);
                try (Statement statement = connection.createStatement()) {
                    statement.execute("LISTEN minikestra");
                }
                PGConnection postgres = connection.unwrap(PGConnection.class);
                log.info("listening on postgres channel minikestra");
                while (running.get()) {
                    PGNotification[] notes = postgres.getNotifications(5_000);
                    if (notes == null || notes.length == 0) {
                        hub.keepalive();
                        continue;
                    }
                    for (PGNotification note : notes) {
                        hub.publish(note.getParameter());
                    }
                }
            } catch (Exception exception) {
                if (!running.get()) {
                    return;
                }
                log.warn("postgres listen dropped: {}", exception.getMessage());
                try {
                    Thread.sleep(1_000);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        if (thread != null) {
            thread.interrupt();
        }
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }
}
