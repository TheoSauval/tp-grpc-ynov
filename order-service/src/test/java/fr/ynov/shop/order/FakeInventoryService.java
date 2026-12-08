package fr.ynov.shop.order;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import fr.ynov.shop.common.v1.SkuQuantity;
import fr.ynov.shop.inventory.v1.InventoryServiceGrpc;
import fr.ynov.shop.inventory.v1.ReleaseReservationRequest;
import fr.ynov.shop.inventory.v1.ReleaseReservationResponse;
import fr.ynov.shop.inventory.v1.ReserveRequest;
import fr.ynov.shop.inventory.v1.ReserveResponse;
import fr.ynov.shop.inventory.v1.ReservedLine;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

/** Faux inventaire (réservation tout ou rien) pilotable par les tests. */
class FakeInventoryService extends InventoryServiceGrpc.InventoryServiceImplBase {

    private final Map<String, Integer> stock = new HashMap<>();

    private final Map<String, List<SkuQuantity>> reservations = new HashMap<>();

    private final AtomicInteger sequence = new AtomicInteger();

    final List<String> reserveCalls = new CopyOnWriteArrayList<>();

    final List<String> releaseCalls = new CopyOnWriteArrayList<>();

    /** Latence ajoutée APRÈS application de la réservation (réponse perdue côté appelant). */
    volatile Duration delayAfterReserve = Duration.ZERO;

    synchronized void reset() {
        this.stock.clear();
        this.stock.putAll(Map.of("BOOK-001", 10, "BOOK-002", 3, "ELEC-001", 5));
        this.reservations.clear();
        this.reserveCalls.clear();
        this.releaseCalls.clear();
        this.delayAfterReserve = Duration.ZERO;
    }

    synchronized int stock(String sku) {
        return this.stock.getOrDefault(sku, 0);
    }

    @Override
    public void reserve(ReserveRequest request, StreamObserver<ReserveResponse> responseObserver) {
        this.reserveCalls.add(request.getReference());
        ReserveResponse response;
        synchronized (this) {
            Map<String, Integer> needed = new HashMap<>();
            request.getLinesList().forEach((l) -> needed.merge(l.getSku(), l.getQuantity(), Integer::sum));
            for (var entry : needed.entrySet()) {
                if (stock(entry.getKey()) < entry.getValue()) {
                    responseObserver.onError(Status.FAILED_PRECONDITION
                        .withDescription("Stock insuffisant pour " + entry.getKey())
                        .asRuntimeException());
                    return;
                }
            }
            ReserveResponse.Builder builder = ReserveResponse.newBuilder().setReference(request.getReference());
            for (SkuQuantity line : request.getLinesList()) {
                int remaining = this.stock.merge(line.getSku(), -line.getQuantity(), Integer::sum);
                builder.addLines(ReservedLine.newBuilder()
                    .setSku(line.getSku())
                    .setQuantity(line.getQuantity())
                    .setReservationId("RES-" + this.sequence.incrementAndGet())
                    .setRemainingQuantity(remaining));
            }
            this.reservations.put(request.getReference(), request.getLinesList());
            response = builder.build();
        }
        FakeCatalogService.sleep(this.delayAfterReserve);
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public synchronized void releaseReservation(ReleaseReservationRequest request,
            StreamObserver<ReleaseReservationResponse> responseObserver) {
        this.releaseCalls.add(request.getReference());
        List<SkuQuantity> lines = this.reservations.remove(request.getReference());
        if (lines != null) {
            lines.forEach((l) -> this.stock.merge(l.getSku(), l.getQuantity(), Integer::sum));
        }
        responseObserver.onNext(ReleaseReservationResponse.newBuilder()
            .setReleasedLines(lines != null ? lines.size() : 0)
            .build());
        responseObserver.onCompleted();
    }
}
