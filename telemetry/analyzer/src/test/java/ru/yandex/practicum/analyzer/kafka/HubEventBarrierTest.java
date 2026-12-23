package ru.yandex.practicum.analyzer.kafka;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class HubEventBarrierTest {
    private final TopicPartition first = new TopicPartition("telemetry.hubs.v1", 0);
    private final TopicPartition second = new TopicPartition("telemetry.hubs.v1", 1);

    @Test
    void waitsUntilEveryPartitionIsCaughtUp() {
        var target = Map.of(first, 7L, second, 3L);
        assertFalse(HubEventBarrier.isCaughtUp(target, Map.of(first, new OffsetAndMetadata(7L))));
        assertFalse(HubEventBarrier.isCaughtUp(target,
                Map.of(first, new OffsetAndMetadata(7L), second, new OffsetAndMetadata(2L))));
        assertTrue(HubEventBarrier.isCaughtUp(target,
                Map.of(first, new OffsetAndMetadata(8L), second, new OffsetAndMetadata(3L))));
    }

    @Test
    void emptyPartitionDoesNotRequireCommittedOffset() {
        assertTrue(HubEventBarrier.isCaughtUp(Map.of(first, 0L), Map.of()));
    }
}
