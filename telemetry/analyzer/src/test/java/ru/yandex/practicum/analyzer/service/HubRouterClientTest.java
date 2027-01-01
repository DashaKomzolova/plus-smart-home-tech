package ru.yandex.practicum.analyzer.service;

import com.google.protobuf.Empty;
import io.grpc.Status;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.Mockito.*;

class HubRouterClientTest {
    @Test
    void sendsRemainingActionsEvenWhenOneCallFails() {
        var stub = mock(HubRouterControllerGrpc.HubRouterControllerBlockingStub.class);
        when(stub.withDeadlineAfter(5, TimeUnit.SECONDS)).thenReturn(stub);

        HubRouterClient client = new HubRouterClient();
        ReflectionTestUtils.setField(client, "client", stub);

        var failed = DeviceActionRequest.newBuilder().setHubId("hub-1").build();
        var next = DeviceActionRequest.newBuilder().setHubId("hub-2").build();
        when(stub.handleDeviceAction(failed)).thenThrow(Status.UNAVAILABLE.asRuntimeException());
        when(stub.handleDeviceAction(next)).thenReturn(Empty.getDefaultInstance());

        assertDoesNotThrow(() -> List.of(failed, next).forEach(client::send));

        verify(stub).handleDeviceAction(failed);
        verify(stub).handleDeviceAction(next);
    }
}
