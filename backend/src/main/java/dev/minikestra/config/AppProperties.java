package dev.minikestra.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "minikestra")
public record AppProperties(
        String role,
        Worker worker,
        Scheduler scheduler,
        Reaper reaper,
        Seed seed
) {

    public AppProperties {
        if (role == null || role.isBlank()) {
            role = "all";
        }
        if (!role.equals("api") && !role.equals("worker") && !role.equals("all")) {
            throw new IllegalArgumentException("minikestra.role must be api, worker, or all");
        }
    }

    public record Worker(
            String id,
            Duration pollInterval,
            Duration heartbeatInterval,
            int concurrency,
            Duration staleAfter
    ) {}

    public record Scheduler(boolean enabled, Duration pollInterval) {}

    public record Reaper(boolean enabled, Duration interval) {}

    public record Seed(boolean enabled) {}

    public boolean runsWorker() {
        return "worker".equals(role) || "all".equals(role);
    }

    public boolean runsApiServices() {
        return "api".equals(role) || "all".equals(role);
    }

    public boolean runsScheduler() {
        return scheduler.enabled() && runsApiServices();
    }

    public boolean runsReaper() {
        return reaper.enabled() && runsApiServices();
    }
}
