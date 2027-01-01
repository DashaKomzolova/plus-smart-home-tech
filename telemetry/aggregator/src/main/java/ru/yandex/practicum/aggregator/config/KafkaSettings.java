package ru.yandex.practicum.aggregator.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.Map;

@ConfigurationProperties(prefix = "aggregator.kafka")
public record KafkaSettings(
        String inputTopic,
        String outputTopic,
        Duration pollTimeout,
        Map<String, String> consumer,
        Map<String, String> producer
) {
}