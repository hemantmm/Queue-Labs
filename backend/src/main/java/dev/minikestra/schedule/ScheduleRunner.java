package dev.minikestra.schedule;

import dev.minikestra.config.AppProperties;
import dev.minikestra.db.ScheduleRepository;
import dev.minikestra.domain.CronExpressions;
import dev.minikestra.domain.TriggerType;
import dev.minikestra.execution.ExecutionService;
import java.time.Instant;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@Component
public class ScheduleRunner {

    private static final Logger log = LoggerFactory.getLogger(ScheduleRunner.class);

    private final AppProperties properties;
    private final ScheduleRepository schedules;
    private final ExecutionService executions;
    private final TransactionTemplate transactions;

    public ScheduleRunner(
            AppProperties properties,
            ScheduleRepository schedules,
            ExecutionService executions,
            PlatformTransactionManager transactionManager
    ) {
        this.properties = properties;
        this.schedules = schedules;
        this.executions = executions;
        this.transactions = new TransactionTemplate(transactionManager);
    }

    @Scheduled(fixedDelayString = "${minikestra.scheduler.poll-interval:1s}")
    public void tick() {
        if (!properties.runsScheduler()) {
            return;
        }
        for (String workflowId : schedules.dueIds()) {
            try {
                transactions.executeWithoutResult(status -> fire(workflowId));
            } catch (RuntimeException exception) {
                log.warn("schedule for {} failed: {}", workflowId, exception.getMessage());
                skipAhead(workflowId);
            }
        }
    }

    private void fire(String workflowId) {
        var schedule = schedules.lockIfDue(workflowId);
        if (schedule.isEmpty()) {
            return;
        }
        executions.trigger(workflowId, Map.of(), TriggerType.SCHEDULE);
        Instant next = CronExpressions.nextAfter(schedule.get().cron(), Instant.now());
        schedules.markFired(workflowId, next, Instant.now());
        log.info("scheduled run of {} queued, next fire at {}", workflowId, next);
    }

    private void skipAhead(String workflowId) {
        try {
            transactions.executeWithoutResult(status -> schedules.lockIfDue(workflowId).ifPresent(schedule -> {
                Instant next = CronExpressions.nextAfter(schedule.cron(), Instant.now());
                schedules.markFired(workflowId, next, Instant.now());
            }));
        } catch (RuntimeException exception) {
            log.warn("could not advance schedule for {}: {}", workflowId, exception.getMessage());
        }
    }
}
