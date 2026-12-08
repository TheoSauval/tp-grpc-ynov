package fr.ynov.shop.catalog;

import java.time.Duration;

import fr.ynov.shop.catalog.v1.CatalogServiceGrpc;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.grpc.server.GlobalServerInterceptor;
import org.springframework.stereotype.Component;

/**
 * Ralentit artificiellement les appels à CatalogService (propriété {@code catalog.simulated-latency}).
 * Sert uniquement à la recette (dépendance lente) ; inactif par défaut (0 ms).
 */
@Component
@GlobalServerInterceptor
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
public class SimulatedLatencyInterceptor implements ServerInterceptor {

    private static final Logger log = LoggerFactory.getLogger(SimulatedLatencyInterceptor.class);

    private final Duration latency;

    public SimulatedLatencyInterceptor(@Value("${catalog.simulated-latency:0ms}") Duration latency) {
        this.latency = latency;
        if (!latency.isZero()) {
            log.warn("Latence artificielle activée sur CatalogService : {}", latency);
        }
    }

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(ServerCall<ReqT, RespT> call, Metadata headers,
            ServerCallHandler<ReqT, RespT> next) {
        boolean catalogCall = CatalogServiceGrpc.SERVICE_NAME.equals(call.getMethodDescriptor().getServiceName());
        if (catalogCall && !this.latency.isZero()) {
            try {
                Thread.sleep(this.latency);
            }
            catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                call.close(Status.CANCELLED.withDescription("Interrompu"), new Metadata());
                return new ServerCall.Listener<>() {
                };
            }
        }
        return next.startCall(call, headers);
    }
}
