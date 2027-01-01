package ru.yandex.practicum.aggregator;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import ru.yandex.practicum.aggregator.config.KafkaSettings;
import ru.yandex.practicum.aggregator.service.AggregationStarter;

@SpringBootApplication
@EnableConfigurationProperties(KafkaSettings.class)
public class AggregatorApp {

    public static void main(String[] args) {
        try (var context = SpringApplication.run(AggregatorApp.class, args)) {
            context.getBean(AggregationStarter.class).start();
        }
    }
}