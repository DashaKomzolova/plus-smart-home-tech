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

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import ru.yandex.practicum.analyzer.repository.ScenarioLinkRepository.LinkRow;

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
        Object payload = event.getPayload();
        log.info("Processing hub event: hub={}, timestamp={}, payload={}",
                hubId, event.getTimestamp(), payload == null ? null : payload.getClass().getSimpleName());
        switch (payload) {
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
            throw new IllegalStateException("Sensor " + sensorId + " already belongs to another hub");
        }
    }

    private void removeDevice(String hubId, String sensorId) {
        sensors.findByIdAndHubId(sensorId, hubId).ifPresent(sensor -> {
            List<Long> scenarioIds = links.findScenarioIdsForSensor(sensorId);
            if (!scenarioIds.isEmpty()) {
                links.clearScenarios(scenarioIds);
                scenarios.deleteAllByIdInBatch(scenarioIds);
            }
            sensors.delete(sensor);
        });
    }

    private void saveScenario(String hubId, ScenarioAddedEventAvro event) {
        List<ScenarioConditionAvro> conditionEvents = event.getConditions();
        List<DeviceActionAvro> actionEvents = event.getActions();
        Set<String> requiredSensors = Stream.concat(
                        conditionEvents.stream().map(ScenarioConditionAvro::getSensorId),
                        actionEvents.stream().map(DeviceActionAvro::getSensorId))
                .collect(Collectors.toSet());

        if (!requiredSensors.isEmpty()) {
            Set<String> existingSensors = sensors.findAllByHubIdAndIdIn(hubId, requiredSensors).stream()
                    .map(Sensor::getId)
                    .collect(Collectors.toSet());
            if (!existingSensors.containsAll(requiredSensors)) {
                Set<String> missing = new HashSet<>(requiredSensors);
                missing.removeAll(existingSensors);
                throw new IllegalArgumentException("Scenario " + event.getName()
                        + " refers to unknown sensors of hub " + hubId + ": " + missing);
            }
        }

        Scenario scenario = scenarios.findByHubIdAndName(hubId, event.getName())
                .orElseGet(() -> scenarios.saveAndFlush(new Scenario(hubId, event.getName())));

        links.clearScenarios(List.of(scenario.getId()));

        List<Condition> savedConditions = conditions.saveAllAndFlush(conditionEvents.stream()
                .map(c -> new Condition(c.getType(), c.getOperation(), integerValue(c.getValue())))
                .toList());
        List<LinkRow> conditionLinks = new ArrayList<>();
        for (int i = 0; i < savedConditions.size(); i++) {
            conditionLinks.add(new LinkRow(conditionEvents.get(i).getSensorId(), savedConditions.get(i).getId()));
        }
        links.linkConditions(scenario.getId(), conditionLinks);

        List<Action> savedActions = actions.saveAllAndFlush(actionEvents.stream()
                .map(a -> new Action(a.getType(), integerValue(a.getValue())))
                .toList());
        List<LinkRow> actionLinks = new ArrayList<>();
        for (int i = 0; i < savedActions.size(); i++) {
            actionLinks.add(new LinkRow(actionEvents.get(i).getSensorId(), savedActions.get(i).getId()));
        }
        links.linkActions(scenario.getId(), actionLinks);
        log.info("Scenario saved: hub={}, name={}, conditions={}, actions={}",
                hubId, event.getName(), conditionEvents.size(), actionEvents.size());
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
        links.clearScenarios(List.of(scenario.getId()));
        scenarios.delete(scenario);
    }
}
