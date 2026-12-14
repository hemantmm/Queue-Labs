package dev.minikestra.config;

import java.net.InetAddress;
import java.util.UUID;
import org.springframework.stereotype.Component;

@Component
public class WorkerIdentity {

    private final String id;

    public WorkerIdentity(AppProperties properties) {
        String configured = properties.worker().id();
        if (configured != null && !configured.isBlank()) {
            this.id = configured.trim();
            return;
        }
        String host = "worker";
        try {
            host = InetAddress.getLocalHost().getHostName();
        } catch (Exception ignored) {
            // Fall back to a random suffix so two local processes still differ.
        }
        this.id = host + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    public String id() {
        return id;
    }
}
