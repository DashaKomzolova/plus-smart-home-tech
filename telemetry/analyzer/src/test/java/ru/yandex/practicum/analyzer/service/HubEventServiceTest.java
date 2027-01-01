package ru.yandex.practicum.analyzer.service;

import org.junit.jupiter.api.Test;
import ru.yandex.practicum.analyzer.repository.*;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;

class HubEventServiceTest {
    @Test
    void rejectsScenarioWithMissingSensorBeforeWritingAnything() {
        SensorRepository sensors = mock(SensorRepository.class);
        ScenarioRepository scenarios = mock(ScenarioRepository.class);
        ConditionRepository conditions = mock(ConditionRepository.class);
        ActionRepository actions = mock(ActionRepository.class);
        ScenarioLinkRepository links = mock(ScenarioLinkRepository.class);
        HubEventService service = new HubEventService(sensors, scenarios, conditions, actions, links);

        HubEventAvro event = mock(HubEventAvro.class);
        ScenarioAddedEventAvro scenario = mock(ScenarioAddedEventAvro.class);
        ScenarioConditionAvro condition = mock(ScenarioConditionAvro.class);
        DeviceActionAvro action = mock(DeviceActionAvro.class);
        when(event.getHubId()).thenReturn("hub-1");
        when(event.getPayload()).thenReturn(scenario);
        when(scenario.getName()).thenReturn("test");
        when(scenario.getConditions()).thenReturn(List.of(condition));
        when(scenario.getActions()).thenReturn(List.of(action));
        when(condition.getSensorId()).thenReturn("motion");
        when(action.getSensorId()).thenReturn("light");
        when(sensors.findAllByHubIdAndIdIn("hub-1", Set.of("motion", "light")))
                .thenReturn(List.of());

        assertThrows(IllegalArgumentException.class, () -> service.handle(event));

        verify(sensors).findAllByHubIdAndIdIn("hub-1", Set.of("motion", "light"));
        verifyNoMoreInteractions(sensors);
        verifyNoInteractions(scenarios, conditions, actions, links);
    }
}
