package dev.minikestra.worker;

import dev.minikestra.config.AppProperties;
import dev.minikestra.db.TaskRunRepository;
import dev.minikestra.execution.ExecutionService;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class Reaper {

    private static final Logger log = LoggerFactory.getLogger(Reaper.class);

    private final AppProperties properties;
    private final TaskRunRepository taskRuns;
    private final ExecutionService executions;

    public Reaper(AppProperties properties, TaskRunRepository taskRuns, ExecutionService executions) {
        this.properties = properties;
        this.taskRuns = taskRuns;
        this.executions = executions;
    }

    @Scheduled(fixedDelayString = "${minikestra.reaper.interval:5s}")
    public void reap() {
        if (!properties.runsReaper()) {
            return;
        }
        Instant cutoff = Instant.now().minus(properties.worker().staleAfter());
        for (var stale : taskRuns.findStale(cutoff)) {
            try {
                executions.recoverStale(stale, cutoff);
            } catch (RuntimeException exception) {
                log.warn("reaper could not recover task {}: {}", stale.id(), exception.toString());
            }
        }
    }
}
