package ru.yandex.practicum.collector.mapper;

import org.apache.avro.specific.SpecificRecordBase;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.collector.model.hub.*;
import ru.yandex.practicum.kafka.telemetry.event.*;

@Component
public class HubEventMapper {

    public HubEventAvro toAvro(HubEvent event) {

        SpecificRecordBase payload = switch (event) {

            case DeviceAddedEvent e ->
                    DeviceAddedEventAvro.newBuilder()
                            .setId(e.getId())
                            .setType(DeviceTypeAvro.valueOf(
                                    e.getDeviceType().name()
                            ))
                            .build();

            case DeviceRemovedEvent e ->
                    DeviceRemovedEventAvro.newBuilder()
                            .setId(e.getId())
                            .build();

            case ScenarioAddedEvent e ->
                    ScenarioAddedEventAvro.newBuilder()
                            .setName(e.getName())
                            .setConditions(
                                    e.getConditions().stream()
                                            .map(this::toAvroCondition)
                                            .toList()
                            )
                            .setActions(
                                    e.getActions().stream()
                                            .map(this::toAvroAction)
                                            .toList()
                            )
                            .build();

            case ScenarioRemovedEvent e ->
                    ScenarioRemovedEventAvro.newBuilder()
                            .setName(e.getName())
                            .build();

            default -> throw new IllegalArgumentException(
                    "Unknown hub event: " + event.getType()
            );
        };

        return HubEventAvro.newBuilder()
                .setHubId(event.getHubId())
                .setTimestamp(event.getTimestamp())
                .setPayload(payload)
                .build();
    }

    private ScenarioConditionAvro toAvroCondition(
            ScenarioCondition condition
    ) {
        return ScenarioConditionAvro.newBuilder()
                .setSensorId(condition.getSensorId())
                .setType(ConditionTypeAvro.valueOf(
                        condition.getType().name()
                ))
                .setOperation(ConditionOperationAvro.valueOf(
                        condition.getOperation().name()
                ))
                .setValue(convertConditionValue(condition))
                .build();
    }

    private DeviceActionAvro toAvroAction(DeviceAction action) {
        return DeviceActionAvro.newBuilder()
                .setSensorId(action.getSensorId())
                .setType(ActionTypeAvro.valueOf(
                        action.getType().name()
                ))
                .setValue(action.getValue())
                .build();
    }

    private Object convertConditionValue(ScenarioCondition condition) {
        Integer value = condition.getValue();

        if (value == null) {
            return null;
        }

        if ((condition.getType() == ConditionType.MOTION
                || condition.getType() == ConditionType.SWITCH)
                && (value == 0 || value == 1)) {
            return value == 1;
        }

        return value;
    }
}