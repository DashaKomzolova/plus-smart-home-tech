package ru.yandex.practicum.collector.kafka;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaProducerClient {

    private final Producer<String, SpecificRecordBase> producer;

    @Value("${collector.kafka.topics.sensors}")
    private String sensorsTopic;

    @Value("${collector.kafka.topics.hubs}")
    private String hubsTopic;

    public CompletableFuture<Void> sendSensorEvent(SensorEventAvro event) {
        return send(
                sensorsTopic,
                event.getHubId(),
                event.getTimestamp(),
                event
        );
    }

    public CompletableFuture<Void> sendHubEvent(HubEventAvro event) {
        return send(
                hubsTopic,
                event.getHubId(),
                event.getTimestamp(),
                event
        );
    }

    private CompletableFuture<Void> send(
            String topic,
            String key,
            Instant timestamp,
            SpecificRecordBase value
    ) {
        CompletableFuture<Void> future = new CompletableFuture<>();

        ProducerRecord<String, SpecificRecordBase> record =
                new ProducerRecord<>(
                        topic,
                        null,
                        timestamp.toEpochMilli(),
                        key,
                        value
                );

        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                log.error("Failed to send event to topic {}", topic, exception);
                future.completeExceptionally(exception);
            } else {
                future.complete(null);
            }
        });

        return future;
    }
}
