package ru.yandex.practicum.collector.mapper;

import org.apache.avro.specific.SpecificRecordBase;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.grpc.telemetry.event.*;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.time.Instant;

@Component
public class SensorEventMapper {

    public SensorEventAvro toAvro(SensorEventProto event) {

        Instant timestamp = Instant.ofEpochSecond(
                event.getTimestamp().getSeconds(),
                event.getTimestamp().getNanos()
        );

        SpecificRecordBase payload = switch (event.getPayloadCase()) {

            case MOTION_SENSOR -> {
                var sensor = event.getMotionSensor();

                yield MotionSensorAvro.newBuilder()
                        .setLinkQuality(sensor.getLinkQuality())
                        .setMotion(sensor.getMotion())
                        .setVoltage(sensor.getVoltage())
                        .build();
            }

            case TEMPERATURE_SENSOR -> {
                var sensor = event.getTemperatureSensor();

                yield TemperatureSensorAvro.newBuilder()
                        .setId(event.getId())
                        .setHubId(event.getHubId())
                        .setTimestamp(timestamp)
                        .setTemperatureC(sensor.getTemperatureC())
                        .setTemperatureF(sensor.getTemperatureF())
                        .build();
            }

            case LIGHT_SENSOR -> {
                var sensor = event.getLightSensor();

                yield LightSensorAvro.newBuilder()
                        .setLinkQuality(sensor.getLinkQuality())
                        .setLuminosity(sensor.getLuminosity())
                        .build();
            }

            case CLIMATE_SENSOR -> {
                var sensor = event.getClimateSensor();

                yield ClimateSensorAvro.newBuilder()
                        .setTemperatureC(sensor.getTemperatureC())
                        .setHumidity(sensor.getHumidity())
                        .setCo2Level(sensor.getCo2Level())
                        .build();
            }

            case SWITCH_SENSOR ->
                    SwitchSensorAvro.newBuilder()
                            .setState(event.getSwitchSensor().getState())
                            .build();

            default -> throw new IllegalArgumentException(
                    "Unknown sensor event: " + event.getPayloadCase()
            );
        };

        return SensorEventAvro.newBuilder()
                .setId(event.getId())
                .setHubId(event.getHubId())
                .setTimestamp(timestamp)
                .setPayload(payload)
                .build();
    }
}