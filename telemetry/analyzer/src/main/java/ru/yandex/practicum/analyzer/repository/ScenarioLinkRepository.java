package ru.yandex.practicum.analyzer.repository;

import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;

import java.util.Collection;
import java.util.HashMap;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Repository
@RequiredArgsConstructor
public class ScenarioLinkRepository {
    private final NamedParameterJdbcTemplate jdbc;

    public record ConditionRow(String sensorId, ConditionTypeAvro type,
                               ConditionOperationAvro operation, Integer value) {}
    public record ActionRow(String sensorId, ActionTypeAvro type, Integer value) {}
    public record LinkRow(String sensorId, long recordId) {}

    public void linkConditions(long scenarioId, List<LinkRow> rows) {
        if (rows.isEmpty()) return;
        List<Object[]> batch = rows.stream()
                .map(row -> new Object[]{scenarioId, row.sensorId(), row.recordId()})
                .toList();
        jdbc.getJdbcOperations().batchUpdate(
                "INSERT INTO scenario_conditions (scenario_id, sensor_id, condition_id) VALUES (?, ?, ?)",
                batch);
    }

    public void linkActions(long scenarioId, List<LinkRow> rows) {
        if (rows.isEmpty()) return;
        List<Object[]> batch = rows.stream()
                .map(row -> new Object[]{scenarioId, row.sensorId(), row.recordId()})
                .toList();
        jdbc.getJdbcOperations().batchUpdate(
                "INSERT INTO scenario_actions (scenario_id, sensor_id, action_id) VALUES (?, ?, ?)",
                batch);
    }

    public Map<Long, List<ConditionRow>> findConditionsByHubId(String hubId) {
        return jdbc.query("""
                SELECT sc.scenario_id, sc.sensor_id, c.type, c.operation, c.value
                FROM scenario_conditions sc
                JOIN scenarios s ON s.id = sc.scenario_id
                JOIN conditions c ON c.id = sc.condition_id
                WHERE s.hub_id = :hubId
                """, Map.of("hubId", hubId), rs -> {
            Map<Long, List<ConditionRow>> result = new HashMap<>();
            while (rs.next()) {
                result.computeIfAbsent(rs.getLong("scenario_id"), id -> new ArrayList<>())
                        .add(new ConditionRow(rs.getString("sensor_id"),
                                ConditionTypeAvro.valueOf(rs.getString("type")),
                                ConditionOperationAvro.valueOf(rs.getString("operation")),
                                (Integer) rs.getObject("value")));
            }
            return result;
        });
    }

    public Map<Long, List<ActionRow>> findActionsByHubId(String hubId) {
        return jdbc.query("""
                SELECT sa.scenario_id, sa.sensor_id, a.type, a.value
                FROM scenario_actions sa
                JOIN scenarios s ON s.id = sa.scenario_id
                JOIN actions a ON a.id = sa.action_id
                WHERE s.hub_id = :hubId
                ORDER BY sa.scenario_id, a.id
                """, Map.of("hubId", hubId), rs -> {
            Map<Long, List<ActionRow>> result = new HashMap<>();
            while (rs.next()) {
                result.computeIfAbsent(rs.getLong("scenario_id"), id -> new ArrayList<>())
                        .add(new ActionRow(rs.getString("sensor_id"),
                                ActionTypeAvro.valueOf(rs.getString("type")),
                                (Integer) rs.getObject("value")));
            }
            return result;
        });
    }

    public List<Long> findScenarioIdsForSensor(String sensorId) {
        return jdbc.queryForList("""
                SELECT scenario_id FROM scenario_conditions WHERE sensor_id = :sensorId
                UNION
                SELECT scenario_id FROM scenario_actions WHERE sensor_id = :sensorId
                """, Map.of("sensorId", sensorId), Long.class);
    }

    public void clearScenarios(Collection<Long> scenarioIds) {
        if (scenarioIds.isEmpty()) return;
        Map<String, ?> params = Map.of("ids", scenarioIds);
        List<Long> conditionIds = jdbc.queryForList(
                "SELECT DISTINCT condition_id FROM scenario_conditions WHERE scenario_id IN (:ids)",
                params, Long.class);
        List<Long> actionIds = jdbc.queryForList(
                "SELECT DISTINCT action_id FROM scenario_actions WHERE scenario_id IN (:ids)",
                params, Long.class);

        jdbc.update("DELETE FROM scenario_conditions WHERE scenario_id IN (:ids)", params);
        jdbc.update("DELETE FROM scenario_actions WHERE scenario_id IN (:ids)", params);

        if (!conditionIds.isEmpty()) {
            jdbc.update("""
                    DELETE FROM conditions WHERE id IN (:ids)
                    AND NOT EXISTS (SELECT 1 FROM scenario_conditions sc WHERE sc.condition_id = conditions.id)
                    """, Map.of("ids", conditionIds));
        }
        if (!actionIds.isEmpty()) {
            jdbc.update("""
                    DELETE FROM actions WHERE id IN (:ids)
                    AND NOT EXISTS (SELECT 1 FROM scenario_actions sa WHERE sa.action_id = actions.id)
                    """, Map.of("ids", actionIds));
        }
    }
}
