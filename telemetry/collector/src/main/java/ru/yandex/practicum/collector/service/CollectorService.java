package ru.yandex.practicum.collector.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.collector.mapper.HubEventMapper;
import ru.yandex.practicum.collector.mapper.SensorEventMapper;
import ru.yandex.practicum.collector.model.hub.HubEvent;
import ru.yandex.practicum.collector.model.sensor.SensorEvent;

import java.util.concurrent.CompletableFuture;

@Slf4j
@Service
@RequiredArgsConstructor
public class CollectorService {

    private final Producer<String, SpecificRecordBase> producer;
    private final SensorEventMapper sensorEventMapper;
    private final HubEventMapper hubEventMapper;

    @Value("${collector.kafka.topics.sensors}")
    private String sensorsTopic;

    @Value("${collector.kafka.topics.hubs}")
    private String hubsTopic;

    public CompletableFuture<Void> collectSensorEvent(SensorEvent event) {
        return send(
                sensorsTopic,
                event.getHubId(),
                sensorEventMapper.toAvro(event)
        );
    }

    public CompletableFuture<Void> collectHubEvent(HubEvent event) {
        return send(
                hubsTopic,
                event.getHubId(),
                hubEventMapper.toAvro(event)
        );
    }

    private CompletableFuture<Void> send(
            String topic,
            String key,
            SpecificRecordBase value
    ) {
        CompletableFuture<Void> future = new CompletableFuture<>();

        ProducerRecord<String, SpecificRecordBase> record =
                new ProducerRecord<>(topic, key, value);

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