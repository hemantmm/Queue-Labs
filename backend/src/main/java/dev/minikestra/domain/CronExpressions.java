package dev.minikestra.domain;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import org.springframework.scheduling.support.CronExpression;

/** Accepts standard 5-field cron (minute hour day month weekday) and stores it as Spring's 6-field form. */
public final class CronExpressions {

    private CronExpressions() {}

    public static String normalize(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("cron expression is empty");
        }
        String trimmed = raw.trim();
        int fields = trimmed.split("\\s+").length;
        if (fields == 5) {
            return "0 " + trimmed;
        }
        if (fields == 6) {
            return trimmed;
        }
        throw new IllegalArgumentException(
                "cron must have 5 fields (minute hour day month weekday), got " + fields);
    }

    public static void validate(String raw) {
        try {
            CronExpression.parse(normalize(raw));
        } catch (IllegalArgumentException exception) {
            throw new IllegalArgumentException("invalid cron '" + raw.trim() + "': " + exception.getMessage());
        }
    }

    public static Instant nextAfter(String raw, Instant instant) {
        CronExpression expression = CronExpression.parse(normalize(raw));
        LocalDateTime next = expression.next(LocalDateTime.ofInstant(instant, ZoneOffset.UTC));
        if (next == null) {
            throw new IllegalArgumentException("cron '" + raw + "' has no next fire time");
        }
        return next.toInstant(ZoneOffset.UTC);
    }
}
