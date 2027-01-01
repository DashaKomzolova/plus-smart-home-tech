package ru.yandex.practicum.collector.mapper;

import org.apache.avro.specific.SpecificRecordBase;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.grpc.telemetry.event.*;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.time.Instant;

@Component
public class HubEventMapper {

    public HubEventAvro toAvro(HubEventProto event) {

        SpecificRecordBase payload = switch (event.getPayloadCase()) {

            case DEVICE_ADDED -> {
                var device = event.getDeviceAdded();

                yield DeviceAddedEventAvro.newBuilder()
                        .setId(device.getId())
                        .setType(DeviceTypeAvro.valueOf(
                                device.getType().name()
                        ))
                        .build();
            }

            case DEVICE_REMOVED ->
                    DeviceRemovedEventAvro.newBuilder()
                            .setId(event.getDeviceRemoved().getId())
                            .build();

            case SCENARIO_ADDED -> {
                var scenario = event.getScenarioAdded();

                yield ScenarioAddedEventAvro.newBuilder()
                        .setName(scenario.getName())
                        .setConditions(
                                scenario.getConditionList().stream()
                                        .map(this::toAvroCondition)
                                        .toList()
                        )
                        .setActions(
                                scenario.getActionList().stream()
                                        .map(this::toAvroAction)
                                        .toList()
                        )
                        .build();
            }

            case SCENARIO_REMOVED ->
                    ScenarioRemovedEventAvro.newBuilder()
                            .setName(event.getScenarioRemoved().getName())
                            .build();

            default -> throw new IllegalArgumentException(
                    "Unknown hub event: " + event.getPayloadCase()
            );
        };

        Instant timestamp = Instant.ofEpochSecond(
                event.getTimestamp().getSeconds(),
                event.getTimestamp().getNanos()
        );

        return HubEventAvro.newBuilder()
                .setHubId(event.getHubId())
                .setTimestamp(timestamp)
                .setPayload(payload)
                .build();
    }

    private ScenarioConditionAvro toAvroCondition(
            ScenarioConditionProto condition
    ) {

        Object value = switch (condition.getValueCase()) {
            case BOOL_VALUE -> condition.getBoolValue();
            case INT_VALUE -> condition.getIntValue();
            case VALUE_NOT_SET -> null;
        };

        return ScenarioConditionAvro.newBuilder()
                .setSensorId(condition.getSensorId())
                .setType(ConditionTypeAvro.valueOf(
                        condition.getType().name()
                ))
                .setOperation(ConditionOperationAvro.valueOf(
                        condition.getOperation().name()
                ))
                .setValue(value)
                .build();
    }

    private DeviceActionAvro toAvroAction(DeviceActionProto action) {

        return DeviceActionAvro.newBuilder()
                .setSensorId(action.getSensorId())
                .setType(ActionTypeAvro.valueOf(
                        action.getType().name()
                ))
                .setValue(action.hasValue() ? action.getValue() : null)
                .build();
    }
}