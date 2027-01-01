package ru.yandex.practicum.aggregator.service;

import org.springframework.stereotype.Service;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.util.*;

@Service
public class AggregationService {

    private final Map<String, Map<String, SensorStateAvro>> hubStates =
            new HashMap<>();

    public Optional<SensorsSnapshotAvro> updateState(SensorEventAvro event) {

        var states = hubStates.computeIfAbsent(
                event.getHubId(),
                id -> new HashMap<>()
        );

        SensorStateAvro oldState = states.get(event.getId());

        if (oldState != null
                && oldState.getTimestamp().isAfter(event.getTimestamp())) {
            return Optional.empty();
        }

        boolean unchanged = oldState != null
                && sameData(oldState.getData(), event.getPayload());

        SensorStateAvro newState = SensorStateAvro.newBuilder()
                .setTimestamp(event.getTimestamp())
                .setData(event.getPayload())
                .build();

        states.put(event.getId(), newState);

        if (unchanged) {
            return Optional.empty();
        }

        SensorsSnapshotAvro snapshot = SensorsSnapshotAvro.newBuilder()
                .setHubId(event.getHubId())
                .setTimestamp(event.getTimestamp())
                .setSensorsState(new HashMap<>(states))
                .build();

        return Optional.of(snapshot);
    }

    private boolean sameData(Object previous, Object current) {
        if (previous instanceof TemperatureSensorAvro oldSensor
                && current instanceof TemperatureSensorAvro newSensor) {
            return oldSensor.getTemperatureC() == newSensor.getTemperatureC()
                    && oldSensor.getTemperatureF() == newSensor.getTemperatureF();
        }

        return Objects.equals(previous, current);
    }
}