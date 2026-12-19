package ru.yandex.practicum.collector.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.collector.kafka.KafkaProducerClient;
import ru.yandex.practicum.collector.mapper.HubEventMapper;
import ru.yandex.practicum.collector.mapper.SensorEventMapper;
import ru.yandex.practicum.collector.model.hub.HubEvent;
import ru.yandex.practicum.collector.model.sensor.SensorEvent;

import java.util.concurrent.CompletableFuture;

@Service
@RequiredArgsConstructor
public class CollectorService {

    private final KafkaProducerClient kafkaProducerClient;
    private final SensorEventMapper sensorEventMapper;
    private final HubEventMapper hubEventMapper;

    public CompletableFuture<Void> collectSensorEvent(SensorEvent event) {
        return kafkaProducerClient.sendSensorEvent(
                sensorEventMapper.toAvro(event)
        );
    }

    public CompletableFuture<Void> collectHubEvent(HubEvent event) {
        return kafkaProducerClient.sendHubEvent(
                hubEventMapper.toAvro(event)
        );
    }
}