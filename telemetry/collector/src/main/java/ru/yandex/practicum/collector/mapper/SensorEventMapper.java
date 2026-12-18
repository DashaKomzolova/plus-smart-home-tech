package ru.yandex.practicum.collector.mapper;

import org.apache.avro.specific.SpecificRecordBase;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.collector.model.sensor.*;
import ru.yandex.practicum.kafka.telemetry.event.*;

@Component
public class SensorEventMapper {

    public SensorEventAvro toAvro(SensorEvent event) {

        SpecificRecordBase payload = switch (event) {

            case ClimateSensorEvent e ->
                    ClimateSensorAvro.newBuilder()
                            .setTemperatureC(e.getTemperatureC())
                            .setHumidity(e.getHumidity())
                            .setCo2Level(e.getCo2Level())
                            .build();

            case LightSensorEvent e ->
                    LightSensorAvro.newBuilder()
                            .setLinkQuality(e.getLinkQuality())
                            .setLuminosity(e.getLuminosity())
                            .build();

            case MotionSensorEvent e ->
                    MotionSensorAvro.newBuilder()
                            .setLinkQuality(e.getLinkQuality())
                            .setMotion(e.getMotion())
                            .setVoltage(e.getVoltage())
                            .build();

            case SwitchSensorEvent e ->
                    SwitchSensorAvro.newBuilder()
                            .setState(e.getState())
                            .build();

            case TemperatureSensorEvent e ->
                    TemperatureSensorAvro.newBuilder()
                            .setId(e.getId())
                            .setHubId(e.getHubId())
                            .setTimestamp(e.getTimestamp())
                            .setTemperatureC(e.getTemperatureC())
                            .setTemperatureF(e.getTemperatureF())
                            .build();

            default -> throw new IllegalArgumentException(
                    "Unknown sensor event: " + event.getType()
            );
        };

        return SensorEventAvro.newBuilder()
                .setId(event.getId())
                .setHubId(event.getHubId())
                .setTimestamp(event.getTimestamp())
                .setPayload(payload)
                .build();
    }
}