package ru.yandex.practicum.analyzer.service;

import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc;

import java.util.concurrent.TimeUnit;

@Service
public class HubRouterClient {
    @GrpcClient("hub-router")
    private HubRouterControllerGrpc.HubRouterControllerBlockingStub client;

    public void send(DeviceActionRequest request) {
        client.withDeadlineAfter(5, TimeUnit.SECONDS).handleDeviceAction(request);
    }
}
