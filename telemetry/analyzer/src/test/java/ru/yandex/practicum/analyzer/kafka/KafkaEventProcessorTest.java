package ru.yandex.practicum.analyzer.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import ru.yandex.practicum.kafka.deserializer.HubEventDeserializer;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.Mockito.*;

class KafkaEventProcessorTest {
    private final String topic = "telemetry.hubs.v1";

    @Test
    @SuppressWarnings("unchecked")
    void commitsOnceWithLatestProcessedOffsetForEachPartition() {
        var consumer = (org.apache.kafka.clients.consumer.Consumer<String, HubEventAvro>)
                mock(org.apache.kafka.clients.consumer.Consumer.class);
        var handler = (java.util.function.Consumer<HubEventAvro>)
                mock(java.util.function.Consumer.class);
        var processor = new KafkaEventProcessor<>(topic, Map.of(), Duration.ofSeconds(1),
                new HubEventDeserializer(), handler);

        HubEventAvro first = mock(HubEventAvro.class);
        HubEventAvro second = mock(HubEventAvro.class);
        HubEventAvro third = mock(HubEventAvro.class);

        TopicPartition p0 = new TopicPartition(topic, 0);
        TopicPartition p1 = new TopicPartition(topic, 1);
        var records = new ConsumerRecords<>(Map.of(
                p0, List.of(new ConsumerRecord<>(topic, 0, 10L, "a", first),
                        new ConsumerRecord<>(topic, 0, 11L, "b", second)),
                p1, List.of(new ConsumerRecord<>(topic, 1, 20L, "c", third))));

        processor.processBatch(consumer, records);

        verify(handler).accept(first);
        verify(handler).accept(second);
        verify(handler).accept(third);
        verify(consumer, times(1)).commitSync(Map.of(
                p0, new OffsetAndMetadata(12L), p1, new OffsetAndMetadata(21L)));
        verifyNoMoreInteractions(consumer);
    }

    @Test
    @SuppressWarnings("unchecked")
    void rejectsInvalidEventAndProcessesFollowingRecord() {
        var consumer = (org.apache.kafka.clients.consumer.Consumer<String, HubEventAvro>)
                mock(org.apache.kafka.clients.consumer.Consumer.class);
        var handler = (java.util.function.Consumer<HubEventAvro>)
                mock(java.util.function.Consumer.class);
        var processor = new KafkaEventProcessor<>(topic, Map.of(), Duration.ofSeconds(1),
                new HubEventDeserializer(), handler);

        HubEventAvro failed = mock(HubEventAvro.class);
        HubEventAvro next = mock(HubEventAvro.class);
        doThrow(new IllegalArgumentException("Invalid event")).when(handler).accept(failed);
        TopicPartition partition = new TopicPartition(topic, 0);
        var records = new ConsumerRecords<>(Map.of(partition,
                List.of(new ConsumerRecord<>(topic, 0, 10L, "a", failed),
                        new ConsumerRecord<>(topic, 0, 11L, "b", next))));

        assertDoesNotThrow(() -> processor.processBatch(consumer, records));

        verify(handler).accept(failed);
        verify(handler).accept(next);
        verify(consumer).commitSync(Map.of(partition, new OffsetAndMetadata(12L)));
        verifyNoMoreInteractions(consumer);
    }

    @Test
    @SuppressWarnings("unchecked")
    void retriesTemporaryFailureWithoutCommittingPastIt() {
        var consumer = (org.apache.kafka.clients.consumer.Consumer<String, HubEventAvro>)
                mock(org.apache.kafka.clients.consumer.Consumer.class);
        var handler = (java.util.function.Consumer<HubEventAvro>)
                mock(java.util.function.Consumer.class);
        var processor = new KafkaEventProcessor<>(topic, Map.of(), Duration.ofSeconds(1),
                new HubEventDeserializer(), handler);

        HubEventAvro first = mock(HubEventAvro.class);
        HubEventAvro failed = mock(HubEventAvro.class);
        HubEventAvro deferred = mock(HubEventAvro.class);
        HubEventAvro otherPartition = mock(HubEventAvro.class);
        doThrow(new IllegalStateException("Temporary failure")).when(handler).accept(failed);

        TopicPartition p0 = new TopicPartition(topic, 0);
        TopicPartition p1 = new TopicPartition(topic, 1);
        var records = new ConsumerRecords<>(Map.of(
                p0, List.of(new ConsumerRecord<>(topic, 0, 10L, "a", first),
                        new ConsumerRecord<>(topic, 0, 11L, "b", failed),
                        new ConsumerRecord<>(topic, 0, 12L, "c", deferred)),
                p1, List.of(new ConsumerRecord<>(topic, 1, 20L, "d", otherPartition))));

        assertDoesNotThrow(() -> processor.processBatch(consumer, records));

        verify(handler).accept(first);
        verify(handler).accept(failed);
        verify(handler, never()).accept(deferred);
        verify(handler).accept(otherPartition);
        verify(consumer).seek(p0, 11L);
        verify(consumer).commitSync(Map.of(
                p0, new OffsetAndMetadata(11L), p1, new OffsetAndMetadata(21L)));
        verifyNoMoreInteractions(consumer);
    }

    @Test
    @SuppressWarnings("unchecked")
    void retriesWholeBatchWhenPreparationFails() {
        var consumer = (org.apache.kafka.clients.consumer.Consumer<String, HubEventAvro>)
                mock(org.apache.kafka.clients.consumer.Consumer.class);
        var handler = (java.util.function.Consumer<HubEventAvro>)
                mock(java.util.function.Consumer.class);
        var processor = new KafkaEventProcessor<>(topic, Map.of(), Duration.ofSeconds(1),
                new HubEventDeserializer(), handler, c -> {
                    throw new IllegalStateException("Hub consumer lag");
                });

        TopicPartition partition = new TopicPartition(topic, 0);
        var records = new ConsumerRecords<>(Map.of(partition,
                List.of(new ConsumerRecord<>(topic, 0, 7L, "a", mock(HubEventAvro.class)))));

        assertDoesNotThrow(() -> processor.processBatch(consumer, records));

        verifyNoInteractions(handler);
        verify(consumer).seek(partition, 7L);
        verifyNoMoreInteractions(consumer);
    }
}
