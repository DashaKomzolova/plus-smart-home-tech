package ru.yandex.practicum.collector.controller;

import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import ru.yandex.practicum.collector.model.hub.HubEvent;
import ru.yandex.practicum.collector.model.sensor.SensorEvent;
import ru.yandex.practicum.collector.service.CollectorService;

import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/events")
@RequiredArgsConstructor
public class CollectorController {

    private final CollectorService collectorService;

    @PostMapping("/sensors")
    public CompletableFuture<Void> collectSensorEvent(
            @Valid @RequestBody SensorEvent event
    ) {
        return collectorService.collectSensorEvent(event);
    }

    @PostMapping("/hubs")
    public CompletableFuture<Void> collectHubEvent(
            @Valid @RequestBody HubEvent event
    ) {
        return collectorService.collectHubEvent(event);
    }
}