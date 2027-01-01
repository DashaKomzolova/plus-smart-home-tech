package ru.yandex.practicum.analyzer.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.repository.ScenarioLinkRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioLinkRepository.ActionRow;
import ru.yandex.practicum.analyzer.repository.ScenarioLinkRepository.ConditionRow;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SnapshotServiceTest {
    private final ScenarioRepository scenarios = mock(ScenarioRepository.class);
    private final ScenarioLinkRepository links = mock(ScenarioLinkRepository.class);
    private final SnapshotService service = new SnapshotService(scenarios, links);
    private final Instant timestamp = Instant.parse("2026-01-01T10:00:00Z");

    @BeforeEach
    void configureScenario() {
        Scenario scenario = mock(Scenario.class);
        when(scenario.getId()).thenReturn(1L);
        when(scenario.getName()).thenReturn("switch-on");
        when(scenarios.findByHubId("hub-1")).thenReturn(List.of(scenario));
        when(links.findConditionsByHubId("hub-1")).thenReturn(Map.of(1L, List.of(
                new ConditionRow("motion", ConditionTypeAvro.MOTION, ConditionOperationAvro.EQUALS, 1),
                new ConditionRow("light", ConditionTypeAvro.LUMINOSITY, ConditionOperationAvro.LOWER_THAN, 50)
        )));
        when(links.findActionsByHubId("hub-1")).thenReturn(Map.of(1L, List.of(
                new ActionRow("switch", ActionTypeAvro.ACTIVATE, null)
        )));
    }

    @Test
    void sendsActionWhenAllConditionsAreTrue() {
        var requests = service.findActions(snapshot(true, 20));
        assertEquals(1, requests.size());
        var request = requests.getFirst();
        assertEquals("hub-1", request.getHubId());
        assertEquals("switch-on", request.getScenarioName());
        assertEquals("switch", request.getAction().getSensorId());
        assertEquals(ActionTypeProto.ACTIVATE, request.getAction().getType());
        assertFalse(request.getAction().hasValue());
        assertEquals(timestamp.getEpochSecond(), request.getTimestamp().getSeconds());
        assertEquals(timestamp.getNano(), request.getTimestamp().getNanos());
    }

    @Test
    void rejectsScenarioWhenAnyConditionIsFalse() {
        assertTrue(service.findActions(snapshot(false, 20)).isEmpty());
        assertTrue(service.findActions(snapshot(true, 50)).isEmpty());
    }

    @Test
    void rejectsScenarioWhenSensorIsAbsent() {
        var snapshot = SensorsSnapshotAvro.newBuilder()
                .setHubId("hub-1")
                .setTimestamp(timestamp)
                .setSensorsState(Map.of("motion", state(motion(true))))
                .build();
        assertTrue(service.findActions(snapshot).isEmpty());
    }

    @Test
    void loadsConditionsAndActionsOnceForMultipleScenarios() {
        Scenario first = mock(Scenario.class);
        when(first.getId()).thenReturn(1L);
        when(first.getName()).thenReturn("switch-on");
        Scenario second = mock(Scenario.class);
        when(second.getId()).thenReturn(2L);
        when(second.getName()).thenReturn("another-scenario");
        when(scenarios.findByHubId("hub-1")).thenReturn(List.of(first, second));

        assertEquals(1, service.findActions(snapshot(true, 20)).size());
        verify(links, times(1)).findConditionsByHubId("hub-1");
        verify(links, times(1)).findActionsByHubId("hub-1");
    }

    private SensorsSnapshotAvro snapshot(boolean motion, int luminosity) {
        return SensorsSnapshotAvro.newBuilder()
                .setHubId("hub-1")
                .setTimestamp(timestamp)
                .setSensorsState(Map.of(
                        "motion", state(motion(motion)),
                        "light", state(LightSensorAvro.newBuilder()
                                .setLinkQuality(100)
                                .setLuminosity(luminosity)
                                .build())))
                .build();
    }

    private MotionSensorAvro motion(boolean detected) {
        return MotionSensorAvro.newBuilder()
                .setLinkQuality(100)
                .setMotion(detected)
                .setVoltage(220)
                .build();
    }

    private SensorStateAvro state(Object data) {
        return SensorStateAvro.newBuilder().setTimestamp(timestamp).setData(data).build();
    }
}
