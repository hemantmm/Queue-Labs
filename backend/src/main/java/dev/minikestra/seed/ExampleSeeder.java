package dev.minikestra.seed;

import dev.minikestra.config.AppProperties;
import dev.minikestra.config.WorkerIdentity;
import dev.minikestra.error.ConflictException;
import dev.minikestra.workflow.WorkflowService;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Comparator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.ResourcePatternResolver;
import org.springframework.stereotype.Component;
import org.springframework.util.StreamUtils;

@Component
public class ExampleSeeder implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(ExampleSeeder.class);

    private final AppProperties properties;
    private final WorkerIdentity identity;
    private final WorkflowService workflows;
    private final ResourcePatternResolver resources;

    public ExampleSeeder(
            AppProperties properties,
            WorkerIdentity identity,
            WorkflowService workflows,
            ResourcePatternResolver resources
    ) {
        this.properties = properties;
        this.identity = identity;
        this.workflows = workflows;
        this.resources = resources;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        log.info("Minikestra started role={} workerId={}", properties.role(), identity.id());
        if (!properties.seed().enabled() || !properties.runsApiServices()) {
            return;
        }
        Resource[] found = resources.getResources("classpath:examples/*.yaml");
        Arrays.sort(found, Comparator.comparing(resource -> {
            String name = resource.getFilename();
            return name == null ? "" : name;
        }));
        for (Resource resource : found) {
            String yaml = StreamUtils.copyToString(resource.getInputStream(), StandardCharsets.UTF_8);
            try {
                workflows.create(yaml);
                log.info("seeded workflow from {}", resource.getFilename());
            } catch (ConflictException already) {
                log.info("workflow from {} already exists", resource.getFilename());
            }
        }
    }
}
