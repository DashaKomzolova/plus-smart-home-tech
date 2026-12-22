package ru.yandex.practicum.analyzer.kafka;

import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.config.KafkaSettings;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Slf4j
@Component
public class HubEventBarrier {
    private static final Duration WAIT_TIMEOUT = Duration.ofSeconds(5);
    private final String hubTopic;
    private final String hubGroup;
    private final Admin admin;

    public HubEventBarrier(KafkaSettings config) {
        this.hubTopic = config.hubsTopic();
        this.hubGroup = config.hubs().get(ConsumerConfig.GROUP_ID_CONFIG);
        Map<String, Object> properties = new HashMap<>();
        config.hubs().forEach((key, value) -> {
            if (AdminClientConfig.configNames().contains(key)) {
                properties.put(key, value);
            }
        });
        admin = Admin.create(properties);
    }

    /**
     * Wait for the hub consumer to commit every hub event that was already
     * available when this batch of snapshots arrived. Cross-topic ordering
     * is not guaranteed by Kafka, even when both consumers use the same key.
     */
    public void awaitHubEvents(Consumer<?, ?> snapshotConsumer) {
        var partitions = snapshotConsumer.partitionsFor(hubTopic, WAIT_TIMEOUT).stream()
                .map(p -> new TopicPartition(p.topic(), p.partition()))
                .toList();
        var target = snapshotConsumer.endOffsets(partitions, WAIT_TIMEOUT);
        if (target.values().stream().allMatch(offset -> offset == 0)) {
            return;
        }

        long deadline = System.nanoTime() + WAIT_TIMEOUT.toNanos();
        try {
            while (System.nanoTime() < deadline) {
                Map<TopicPartition, OffsetAndMetadata> committed;
                try {
                    committed = admin.listConsumerGroupOffsets(hubGroup)
                            .partitionsToOffsetAndMetadata()
                            .get(Math.max(1L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                } catch (ExecutionException e) {
                    if (e.getCause() instanceof GroupIdNotFoundException) {
                        committed = Map.of();
                    } else {
                        throw e;
                    }
                }

                if (isCaughtUp(target, committed)) {
                    return;
                }
                log.debug("Waiting for hub events: target={}, committed={}", target, committed);
                TimeUnit.MILLISECONDS.sleep(50);
            }
            throw new IllegalStateException("Hub consumer has not caught up to " + target);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for hub events", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Could not verify committed hub offsets", e);
        }
    }

    static boolean isCaughtUp(Map<TopicPartition, Long> target,
                              Map<TopicPartition, OffsetAndMetadata> committed) {
        return target.entrySet().stream().allMatch(entry -> {
            OffsetAndMetadata offset = committed.get(entry.getKey());
            return entry.getValue() == 0 || (offset != null && offset.offset() >= entry.getValue());
        });
    }

    @PreDestroy
    public void close() {
        admin.close(Duration.ofSeconds(2));
    }
}
