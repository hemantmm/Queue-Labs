package dev.minikestra;

import dev.minikestra.config.AppProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
@EnableConfigurationProperties(AppProperties.class)
public class MinikestraApplication {

    public static void main(String[] args) {
        SpringApplication.run(MinikestraApplication.class, args);
    }
}
