package fr.ynov.shop.catalog;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import io.grpc.ForwardingServerCall;
import io.grpc.ForwardingServerCallListener;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.grpc.server.GlobalServerInterceptor;
import org.springframework.stereotype.Component;

/**
 * Trace chaque appel reçu (méthode, code de retour, durée) sans toucher au code métier.
 * Placé en premier (le plus à l'extérieur) pour mesurer la durée totale de l'appel.
 */
@Component
@GlobalServerInterceptor
@Order(Ordered.HIGHEST_PRECEDENCE)
public class CallLoggingInterceptor implements ServerInterceptor {

    private static final Logger log = LoggerFactory.getLogger(CallLoggingInterceptor.class);

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(ServerCall<ReqT, RespT> call, Metadata headers,
            ServerCallHandler<ReqT, RespT> next) {
        String method = call.getMethodDescriptor().getFullMethodName();
        long start = System.nanoTime();
        AtomicBoolean logged = new AtomicBoolean();

        ServerCall<ReqT, RespT> loggingCall = new ForwardingServerCall.SimpleForwardingServerCall<>(call) {
            @Override
            public void close(Status status, Metadata trailers) {
                if (logged.compareAndSet(false, true)) {
                    logCall(method, status.getCode(), start, status.getDescription());
                }
                super.close(status, trailers);
            }
        };
        ServerCall.Listener<ReqT> listener = next.startCall(loggingCall, headers);
        return new ForwardingServerCallListener.SimpleForwardingServerCallListener<>(listener) {
            @Override
            public void onCancel() {
                // Annulation côté client (deadline dépassée, client arrêté...) : close() n'est pas appelé.
                if (logged.compareAndSet(false, true)) {
                    logCall(method, Status.Code.CANCELLED, start, "annulé par le client");
                }
                super.onCancel();
            }
        };
    }

    private static void logCall(String method, Status.Code code, long start, String description) {
        long durationMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        if (code == Status.Code.OK) {
            log.info("gRPC call method={} status={} duration={}ms", method, code, durationMs);
        }
        else {
            log.warn("gRPC call method={} status={} duration={}ms description=\"{}\"", method, code, durationMs,
                    description);
        }
    }
}
