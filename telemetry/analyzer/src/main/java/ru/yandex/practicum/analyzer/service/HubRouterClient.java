package ru.yandex.practicum.analyzer.service;

import io.grpc.StatusRuntimeException;
import lombok.extern.slf4j.Slf4j;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc;

import java.util.concurrent.TimeUnit;

@Slf4j
@Service
public class HubRouterClient {
    @GrpcClient("hub-router")
    private HubRouterControllerGrpc.HubRouterControllerBlockingStub client;

    public void send(DeviceActionRequest request) {
        try {
            client.withDeadlineAfter(5, TimeUnit.SECONDS).handleDeviceAction(request);
        } catch (StatusRuntimeException e) {
            // A failure of one action must not interrupt the remaining actions.
            log.error("Device action failed: hub={}, scenario={}, sensor={}, status={}",
                    request.getHubId(), request.getScenarioName(),
                    request.getAction().getSensorId(), e.getStatus().getCode(), e);
        }
    }
}
