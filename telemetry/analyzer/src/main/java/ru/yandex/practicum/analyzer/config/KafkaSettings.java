package ru.yandex.practicum.analyzer.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.Map;

@ConfigurationProperties(prefix = "analyzer.kafka")
public record KafkaSettings(
        Duration pollTimeout,
        String hubsTopic,
        String snapshotsTopic,
        Map<String, String> hubs,
        Map<String, String> snapshots
) {}
