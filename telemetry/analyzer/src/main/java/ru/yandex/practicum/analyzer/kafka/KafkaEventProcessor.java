package ru.yandex.practicum.analyzer.kafka;

import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Consumer;

@Slf4j
public class KafkaEventProcessor<T extends SpecificRecordBase> implements Runnable {
    private final String topic;
    private final Properties config = new Properties();
    private final Duration pollTimeout;
    private final Deserializer<T> deserializer;
    private final Consumer<T> handler;

    private volatile boolean running = true;
    private volatile KafkaConsumer<String, T> consumer;

    public KafkaEventProcessor(String topic, Map<String, String> config, Duration pollTimeout,
                               Deserializer<T> deserializer, Consumer<T> handler) {
        this.topic = topic;
        this.config.putAll(config);
        this.config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        this.pollTimeout = pollTimeout;
        this.deserializer = deserializer;
        this.handler = handler;
    }

    @Override
    public void run() {
        try (KafkaConsumer<String, T> kafkaConsumer =
                     new KafkaConsumer<>(config, new StringDeserializer(), deserializer)) {
            consumer = kafkaConsumer;
            kafkaConsumer.subscribe(List.of(topic));
            log.info("Started consuming {}", topic);
            while (running) {
                for (var record : kafkaConsumer.poll(pollTimeout)) {
                    if (!running) break;
                    handler.accept(record.value());
                    kafkaConsumer.commitSync(Map.of(
                            new TopicPartition(record.topic(), record.partition()),
                            new OffsetAndMetadata(record.offset() + 1)));
                }
            }
        } catch (WakeupException e) {
            if (running) {
                log.error("Unexpected wakeup for topic {}", topic, e);
                throw e;
            }
        } catch (RuntimeException e) {
            log.error("Processing of {} failed; unprocessed offsets remain uncommitted", topic, e);
            throw e;
        } finally {
            consumer = null;
            log.info("Stopped consuming {}", topic);
        }
    }

    public void stop() {
        running = false;
        KafkaConsumer<String, T> current = consumer;
        if (current != null) {
            current.wakeup();
        }
    }
}
