package ru.yandex.practicum.analyzer.kafka;

import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.config.KafkaSettings;
import ru.yandex.practicum.analyzer.service.HubEventService;
import ru.yandex.practicum.analyzer.service.HubRouterClient;
import ru.yandex.practicum.analyzer.service.SnapshotService;
import ru.yandex.practicum.kafka.deserializer.HubEventDeserializer;
import ru.yandex.practicum.kafka.deserializer.SensorsSnapshotDeserializer;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

@Slf4j
@Component
public class AnalyzerRunner {
    private final KafkaEventProcessor<HubEventAvro> hubs;
    private final KafkaEventProcessor<SensorsSnapshotAvro> snapshots;
    private final Thread hubsThread;
    private final Thread snapshotsThread;

    public AnalyzerRunner(KafkaSettings config, HubEventService hubService,
                          SnapshotService snapshotService, HubRouterClient client,
                          HubEventBarrier hubEventBarrier) {
        hubs = new KafkaEventProcessor<>(config.hubsTopic(), config.hubs(), config.pollTimeout(),
                new HubEventDeserializer(), hubService::handle);
        snapshots = new KafkaEventProcessor<>(config.snapshotsTopic(), config.snapshots(), config.pollTimeout(),
                new SensorsSnapshotDeserializer(),
                snapshot -> snapshotService.findActions(snapshot).forEach(client::send),
                hubEventBarrier::awaitHubEvents);
        hubsThread = new Thread(hubs, "analyzer-hubs");
        snapshotsThread = new Thread(snapshots, "analyzer-snapshots");
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        hubsThread.start();
        snapshotsThread.start();
    }

    @PreDestroy
    public void stop() {
        hubs.stop();
        snapshots.stop();
        try {
            hubsThread.join(15000);
            snapshotsThread.join(15000);
            if (hubsThread.isAlive() || snapshotsThread.isAlive()) {
                log.warn("Kafka workers did not finish within shutdown timeout");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
