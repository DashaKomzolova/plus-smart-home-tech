package ru.yandex.practicum.analyzer.service;

import com.google.protobuf.Timestamp;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.repository.ScenarioLinkRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioLinkRepository.ConditionRow;
import ru.yandex.practicum.analyzer.repository.ScenarioLinkRepository.ActionRow;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Slf4j
@Service
@RequiredArgsConstructor
public class SnapshotService {
    private final ScenarioRepository scenarios;
    private final ScenarioLinkRepository links;

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    public List<DeviceActionRequest> findActions(SensorsSnapshotAvro snapshot) {
        String hubId = snapshot.getHubId();
        List<Scenario> hubScenarios = scenarios.findByHubId(hubId);
        log.info("Processing snapshot: hub={}, timestamp={}, scenarios={}",
                hubId, snapshot.getTimestamp(), hubScenarios.size());
        if (hubScenarios.isEmpty()) return List.of();

        Map<Long, List<ConditionRow>> conditionsByScenario = links.findConditionsByHubId(hubId);
        Map<Long, List<ActionRow>> actionsByScenario = links.findActionsByHubId(hubId);

        List<DeviceActionRequest> requests = new ArrayList<>();
        for (Scenario scenario : hubScenarios) {
            List<ConditionRow> conditions = conditionsByScenario.getOrDefault(scenario.getId(), List.of());
            boolean matched = !conditions.isEmpty() && conditions.stream().allMatch(c -> matches(c, snapshot));
            log.info("Scenario check: hub={}, name={}, matched={}", hubId, scenario.getName(), matched);
            if (matched) {
                for (ActionRow action : actionsByScenario.getOrDefault(scenario.getId(), List.of())) {
                    requests.add(toRequest(hubId, scenario.getName(), action, snapshot.getTimestamp()));
                }
            }
        }
        log.info("Snapshot hub={}: sending {} actions", hubId, requests.size());
        return requests;
    }

    private boolean matches(ConditionRow condition, SensorsSnapshotAvro snapshot) {
        SensorStateAvro state = snapshot.getSensorsState().get(condition.sensorId());
        if (state == null || condition.value() == null) {
            log.debug("Missing state or value for condition {}", condition);
            return false;
        }

        Object data = state.getData();
        Integer actual = switch (condition.type()) {
            case MOTION -> data instanceof MotionSensorAvro m ? (m.getMotion() ? 1 : 0) : null;
            case SWITCH -> data instanceof SwitchSensorAvro s ? (s.getState() ? 1 : 0) : null;
            case LUMINOSITY -> data instanceof LightSensorAvro l ? l.getLuminosity() : null;
            case TEMPERATURE -> {
                if (data instanceof ClimateSensorAvro c) yield c.getTemperatureC();
                if (data instanceof TemperatureSensorAvro t) yield t.getTemperatureC();
                yield null;
            }
            case CO2LEVEL -> data instanceof ClimateSensorAvro c ? c.getCo2Level() : null;
            case HUMIDITY -> data instanceof ClimateSensorAvro c ? c.getHumidity() : null;
        };
        if (actual == null) {
            return false;
        }

        log.debug("Condition: sensor={}, type={}, actual={}, operation={}, expected={}",
                condition.sensorId(), condition.type(), actual, condition.operation(), condition.value());
        int comparison = Integer.compare(actual, condition.value());
        return switch (condition.operation()) {
            case EQUALS -> comparison == 0;
            case GREATER_THAN -> comparison > 0;
            case LOWER_THAN -> comparison < 0;
        };
    }

    private DeviceActionRequest toRequest(String hubId, String scenarioName, ActionRow action,
                                          Instant eventTime) {
        DeviceActionProto.Builder builder = DeviceActionProto.newBuilder()
                .setSensorId(action.sensorId())
                .setType(ActionTypeProto.valueOf(action.type().name()));
        if (action.value() != null) {
            builder.setValue(action.value());
        }

        Timestamp timestamp = Timestamp.newBuilder()
                .setSeconds(eventTime.getEpochSecond())
                .setNanos(eventTime.getNano())
                .build();

        return DeviceActionRequest.newBuilder()
                .setHubId(hubId)
                .setScenarioName(scenarioName)
                .setAction(builder.build())
                .setTimestamp(timestamp)
                .build();
    }
}
