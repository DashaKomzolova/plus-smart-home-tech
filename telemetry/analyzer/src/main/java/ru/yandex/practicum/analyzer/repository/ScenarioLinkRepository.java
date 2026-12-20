package ru.yandex.practicum.analyzer.repository;

import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;

import java.util.List;

@Repository
@RequiredArgsConstructor
public class ScenarioLinkRepository {
    private final JdbcTemplate jdbc;

    public record ConditionRow(String sensorId, ConditionTypeAvro type,
                               ConditionOperationAvro operation, Integer value) {}
    public record ActionRow(String sensorId, ActionTypeAvro type, Integer value) {}

    public void linkCondition(long scenarioId, String sensorId, long conditionId) {
        jdbc.update("INSERT INTO scenario_conditions (scenario_id, sensor_id, condition_id) VALUES (?, ?, ?)",
                scenarioId, sensorId, conditionId);
    }

    public void linkAction(long scenarioId, String sensorId, long actionId) {
        jdbc.update("INSERT INTO scenario_actions (scenario_id, sensor_id, action_id) VALUES (?, ?, ?)",
                scenarioId, sensorId, actionId);
    }

    public List<ConditionRow> findConditions(long scenarioId) {
        return jdbc.query("""
                SELECT sc.sensor_id, c.type, c.operation, c.value
                FROM scenario_conditions sc
                JOIN conditions c ON c.id = sc.condition_id
                WHERE sc.scenario_id = ?
                """,
                (rs, row) -> new ConditionRow(rs.getString("sensor_id"),
                        ConditionTypeAvro.valueOf(rs.getString("type")),
                        ConditionOperationAvro.valueOf(rs.getString("operation")),
                        (Integer) rs.getObject("value")), scenarioId);
    }

    public List<ActionRow> findActions(long scenarioId) {
        return jdbc.query("""
                SELECT sa.sensor_id, a.type, a.value
                FROM scenario_actions sa
                JOIN actions a ON a.id = sa.action_id
                WHERE sa.scenario_id = ?
                ORDER BY a.id
                """,
                (rs, row) -> new ActionRow(rs.getString("sensor_id"),
                        ActionTypeAvro.valueOf(rs.getString("type")),
                        (Integer) rs.getObject("value")), scenarioId);
    }

    public List<Long> findScenarioIdsForSensor(String sensorId) {
        return jdbc.queryForList("""
                SELECT scenario_id FROM scenario_conditions WHERE sensor_id = ?
                UNION
                SELECT scenario_id FROM scenario_actions WHERE sensor_id = ?
                """, Long.class, sensorId, sensorId);
    }

    public void clearScenario(long scenarioId) {
        List<Long> conditionIds = jdbc.queryForList(
                "SELECT condition_id FROM scenario_conditions WHERE scenario_id = ?", Long.class, scenarioId);
        List<Long> actionIds = jdbc.queryForList(
                "SELECT action_id FROM scenario_actions WHERE scenario_id = ?", Long.class, scenarioId);

        jdbc.update("DELETE FROM scenario_conditions WHERE scenario_id = ?", scenarioId);
        jdbc.update("DELETE FROM scenario_actions WHERE scenario_id = ?", scenarioId);

        conditionIds.forEach(id -> jdbc.update("""
                DELETE FROM conditions WHERE id = ?
                AND NOT EXISTS (SELECT 1 FROM scenario_conditions WHERE condition_id = ?)
                """, id, id));
        actionIds.forEach(id -> jdbc.update("""
                DELETE FROM actions WHERE id = ?
                AND NOT EXISTS (SELECT 1 FROM scenario_actions WHERE action_id = ?)
                """, id, id));
    }
}
