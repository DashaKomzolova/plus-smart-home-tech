package ru.yandex.practicum.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.model.Action;
import ru.yandex.practicum.analyzer.model.Condition;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.model.Sensor;
import ru.yandex.practicum.analyzer.repository.*;
import ru.yandex.practicum.kafka.telemetry.event.*;

@Slf4j
@Service
@RequiredArgsConstructor
public class HubEventService {
    private final SensorRepository sensors;
    private final ScenarioRepository scenarios;
    private final ConditionRepository conditions;
    private final ActionRepository actions;
    private final ScenarioLinkRepository links;

    @Transactional
    public void handle(HubEventAvro event) {
        String hubId = event.getHubId();
        switch (event.getPayload()) {
            case DeviceAddedEventAvro added -> addDevice(hubId, added.getId());
            case DeviceRemovedEventAvro removed -> removeDevice(hubId, removed.getId());
            case ScenarioAddedEventAvro added -> saveScenario(hubId, added);
            case ScenarioRemovedEventAvro removed ->
                    scenarios.findByHubIdAndName(hubId, removed.getName()).ifPresent(this::deleteScenario);
            case null, default -> throw new IllegalArgumentException("Unknown hub event payload");
        }
    }

    private void addDevice(String hubId, String sensorId) {
        var existing = sensors.findById(sensorId);
        if (existing.isEmpty()) {
            sensors.save(new Sensor(sensorId, hubId));
        } else if (!hubId.equals(existing.get().getHubId())) {
            log.warn("Sensor {} already belongs to another hub", sensorId);
        }
    }

    private void removeDevice(String hubId, String sensorId) {
        sensors.findByIdAndHubId(sensorId, hubId).ifPresent(sensor -> {
            for (Long scenarioId : links.findScenarioIdsForSensor(sensorId)) {
                scenarios.findById(scenarioId).ifPresent(this::deleteScenario);
            }
            sensors.delete(sensor);
        });
    }

    private void saveScenario(String hubId, ScenarioAddedEventAvro event) {
        boolean validConditions = event.getConditions().stream()
                .allMatch(c -> sensors.findByIdAndHubId(c.getSensorId(), hubId).isPresent());
        boolean validActions = event.getActions().stream()
                .allMatch(a -> sensors.findByIdAndHubId(a.getSensorId(), hubId).isPresent());
        if (!validConditions || !validActions) {
            log.warn("Scenario {} refers to an unknown sensor of hub {}", event.getName(), hubId);
            return;
        }

        Scenario scenario = scenarios.findByHubIdAndName(hubId, event.getName())
                .orElseGet(() -> scenarios.saveAndFlush(new Scenario(hubId, event.getName())));

        links.clearScenario(scenario.getId());
        for (ScenarioConditionAvro c : event.getConditions()) {
            Condition condition = conditions.saveAndFlush(new Condition(
                    c.getType(), c.getOperation(), integerValue(c.getValue())));
            links.linkCondition(scenario.getId(), c.getSensorId(), condition.getId());
        }
        for (DeviceActionAvro a : event.getActions()) {
            Action action = actions.saveAndFlush(new Action(a.getType(), integerValue(a.getValue())));
            links.linkAction(scenario.getId(), a.getSensorId(), action.getId());
        }
    }

    private Integer integerValue(Object value) {
        return switch (value) {
            case Boolean b -> b ? 1 : 0;
            case Integer i -> i;
            case null -> null;
            default -> throw new IllegalArgumentException("Unsupported value: " + value);
        };
    }

    private void deleteScenario(Scenario scenario) {
        links.clearScenario(scenario.getId());
        scenarios.delete(scenario);
    }
}
