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

import static org.junit.jupiter.api.Assertions.assertThrows;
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
    void doesNotCommitBatchWhenHandlingFails() {
        var consumer = (org.apache.kafka.clients.consumer.Consumer<String, HubEventAvro>)
                mock(org.apache.kafka.clients.consumer.Consumer.class);
        var handler = (java.util.function.Consumer<HubEventAvro>)
                mock(java.util.function.Consumer.class);
        var processor = new KafkaEventProcessor<>(topic, Map.of(), Duration.ofSeconds(1),
                new HubEventDeserializer(), handler);

        HubEventAvro first = mock(HubEventAvro.class);
        HubEventAvro failed = mock(HubEventAvro.class);
        doThrow(new IllegalArgumentException("Invalid event")).when(handler).accept(failed);
        var records = new ConsumerRecords<>(Map.of(new TopicPartition(topic, 0),
                List.of(new ConsumerRecord<>(topic, 0, 10L, "a", first),
                        new ConsumerRecord<>(topic, 0, 11L, "b", failed))));

        assertThrows(IllegalArgumentException.class, () -> processor.processBatch(consumer, records));
        verify(handler).accept(first);
        verifyNoInteractions(consumer);
    }
}
