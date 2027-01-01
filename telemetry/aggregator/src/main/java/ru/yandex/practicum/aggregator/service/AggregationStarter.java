package ru.yandex.practicum.aggregator.service;

import jakarta.annotation.PreDestroy;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.aggregator.config.KafkaSettings;
import ru.yandex.practicum.kafka.deserializer.SensorEventDeserializer;
import ru.yandex.practicum.kafka.serializer.GeneralAvroSerializer;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import java.util.*;
import java.util.concurrent.*;

@Component
public class AggregationStarter {

    private final KafkaSettings settings;
    private final AggregationService aggregationService;

    private volatile KafkaConsumer<String, SensorEventAvro> consumer;
    private volatile boolean running = true;

    private final CountDownLatch stopped = new CountDownLatch(1);

    public AggregationStarter(
            KafkaSettings settings,
            AggregationService aggregationService
    ) {
        this.settings = settings;
        this.aggregationService = aggregationService;
    }

    public void start() {

        Properties consumerProperties = new Properties();
        consumerProperties.putAll(settings.consumer());

        Properties producerProperties = new Properties();
        producerProperties.putAll(settings.producer());

        try (
                var kafkaConsumer = new KafkaConsumer<>(
                        consumerProperties,
                        new StringDeserializer(),
                        new SensorEventDeserializer()
                );

                var producer = new KafkaProducer<String, SpecificRecordBase>(
                        producerProperties,
                        new StringSerializer(),
                        new GeneralAvroSerializer()
                )
        ) {
            consumer = kafkaConsumer;

            kafkaConsumer.subscribe(List.of(settings.inputTopic()));

            while (running) {

                var records = kafkaConsumer.poll(settings.pollTimeout());

                List<Future<RecordMetadata>> pending = new ArrayList<>();

                for (var record : records) {
                    aggregationService.updateState(record.value())
                            .ifPresent(snapshot -> pending.add(
                                    producer.send(new ProducerRecord<>(
                                            settings.outputTopic(),
                                            null,
                                            snapshot.getTimestamp().toEpochMilli(),
                                            snapshot.getHubId(),
                                            snapshot
                                    ))
                            ));
                }

                for (var future : pending) {
                    future.get();
                }

                if (!records.isEmpty()) {
                    kafkaConsumer.commitSync();
                }
            }

            producer.flush();

        } catch (WakeupException e) {
            if (running) {
                throw e;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException e) {
            throw new IllegalStateException("Snapshot sending failed", e);
        } finally {
            consumer = null;
            stopped.countDown();
        }
    }

    @PreDestroy
    public void stop() {
        running = false;

        var currentConsumer = consumer;

        if (currentConsumer != null) {
            currentConsumer.wakeup();

            try {
                stopped.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}