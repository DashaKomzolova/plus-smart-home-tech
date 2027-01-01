package ru.yandex.practicum.collector.controller;

import com.google.protobuf.Empty;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import lombok.RequiredArgsConstructor;
import net.devh.boot.grpc.server.service.GrpcService;
import ru.yandex.practicum.collector.service.CollectorService;
import ru.yandex.practicum.grpc.telemetry.collector.CollectorControllerGrpc;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;

import java.util.concurrent.CompletableFuture;

@GrpcService
@RequiredArgsConstructor
public class CollectorController
        extends CollectorControllerGrpc.CollectorControllerImplBase {

    private final CollectorService collectorService;

    @Override
    public void collectSensorEvent(
            SensorEventProto request,
            StreamObserver<Empty> responseObserver
    ) {
        try {
            respond(
                    collectorService.collectSensorEvent(request),
                    responseObserver
            );
        } catch (Exception e) {
            sendError(responseObserver, e);
        }
    }

    @Override
    public void collectHubEvent(
            HubEventProto request,
            StreamObserver<Empty> responseObserver
    ) {
        try {
            respond(
                    collectorService.collectHubEvent(request),
                    responseObserver
            );
        } catch (Exception e) {
            sendError(responseObserver, e);
        }
    }

    private void respond(
            CompletableFuture<Void> future,
            StreamObserver<Empty> responseObserver
    ) {
        future.whenComplete((result, exception) -> {
            if (exception != null) {
                sendError(responseObserver, exception);
            } else {
                responseObserver.onNext(Empty.getDefaultInstance());
                responseObserver.onCompleted();
            }
        });
    }

    private void sendError(
            StreamObserver<Empty> responseObserver,
            Throwable exception
    ) {
        Status status = exception instanceof IllegalArgumentException
                ? Status.INVALID_ARGUMENT
                : Status.INTERNAL;

        responseObserver.onError(
                status.withDescription("Failed to collect event")
                        .withCause(exception)
                        .asRuntimeException()
        );
    }
}