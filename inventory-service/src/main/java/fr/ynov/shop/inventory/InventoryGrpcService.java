package fr.ynov.shop.inventory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import fr.ynov.shop.common.v1.SkuQuantity;
import fr.ynov.shop.inventory.StockStore.InsufficientStockException;
import fr.ynov.shop.inventory.StockStore.Item;
import fr.ynov.shop.inventory.StockStore.ReleasedReferenceException;
import fr.ynov.shop.inventory.v1.GetStockRequest;
import fr.ynov.shop.inventory.v1.InventoryServiceGrpc;
import fr.ynov.shop.inventory.v1.ReleaseReservationRequest;
import fr.ynov.shop.inventory.v1.ReleaseReservationResponse;
import fr.ynov.shop.inventory.v1.ReserveRequest;
import fr.ynov.shop.inventory.v1.ReserveResponse;
import fr.ynov.shop.inventory.v1.ReservedLine;
import fr.ynov.shop.inventory.v1.RestockLine;
import fr.ynov.shop.inventory.v1.RestockSummary;
import fr.ynov.shop.inventory.v1.StockLevel;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

import org.springframework.stereotype.Service;

@Service
public class InventoryGrpcService extends InventoryServiceGrpc.InventoryServiceImplBase {

    private final StockStore store;

    public InventoryGrpcService(StockStore store) {
        this.store = store;
    }

    @Override
    public void getStock(GetStockRequest request, StreamObserver<StockLevel> responseObserver) {
        String sku = request.getSku().strip();
        if (sku.isEmpty()) {
            responseObserver.onError(invalid("La référence (sku) est obligatoire"));
            return;
        }
        responseObserver.onNext(level(sku, this.store.quantity(sku)));
        responseObserver.onCompleted();
    }

    @Override
    public void reserve(ReserveRequest request, StreamObserver<ReserveResponse> responseObserver) {
        if (request.getLinesCount() == 0) {
            responseObserver.onError(invalid("La réservation doit contenir au moins une ligne"));
            return;
        }
        List<Item> lines = new ArrayList<>(request.getLinesCount());
        for (SkuQuantity line : request.getLinesList()) {
            String error = validate(line.getSku(), line.getQuantity());
            if (error != null) {
                responseObserver.onError(invalid(error));
                return;
            }
            lines.add(new Item(line.getSku().strip(), line.getQuantity()));
        }
        String reference = request.getReference().strip();
        try {
            ReserveResponse.Builder response = ReserveResponse.newBuilder().setReference(reference);
            this.store.reserve(reference, lines)
                .forEach((item) -> response.addLines(ReservedLine.newBuilder()
                    .setSku(item.sku())
                    .setQuantity(item.quantity())
                    .setReservationId(item.reservationId())
                    .setRemainingQuantity(item.remaining())));
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        }
        catch (InsufficientStockException ex) {
            responseObserver
                .onError(Status.FAILED_PRECONDITION.withDescription(ex.getMessage()).asRuntimeException());
        }
        catch (ReleasedReferenceException ex) {
            responseObserver.onError(Status.ABORTED.withDescription(ex.getMessage()).asRuntimeException());
        }
        catch (IllegalArgumentException | ArithmeticException ex) {
            responseObserver.onError(invalid(ex.getMessage()));
        }
    }

    @Override
    public void releaseReservation(ReleaseReservationRequest request,
            StreamObserver<ReleaseReservationResponse> responseObserver) {
        String reference = request.getReference().strip();
        if (reference.isEmpty()) {
            responseObserver.onError(invalid("La référence de réservation est obligatoire"));
            return;
        }
        int released = this.store.release(reference);
        responseObserver.onNext(ReleaseReservationResponse.newBuilder().setReleasedLines(released).build());
        responseObserver.onCompleted();
    }

    @Override
    public StreamObserver<RestockLine> restock(StreamObserver<RestockSummary> responseObserver) {
        return new StreamObserver<>() {

            private final List<Item> lines = new ArrayList<>();

            private boolean failed;

            @Override
            public void onNext(RestockLine line) {
                if (this.failed) {
                    return;
                }
                String error = validate(line.getSku(), line.getQuantity());
                if (error != null) {
                    // Rien n'est appliqué : le stock n'est modifié qu'à la fin du flux, en une seule fois.
                    this.failed = true;
                    responseObserver.onError(invalid("Ligne " + (this.lines.size() + 1) + " : " + error));
                    return;
                }
                this.lines.add(new Item(line.getSku().strip(), line.getQuantity()));
            }

            @Override
            public void onError(Throwable t) {
                // Le client a abandonné : rien n'a été appliqué.
            }

            @Override
            public void onCompleted() {
                if (this.failed) {
                    return;
                }
                Map<String, Integer> levels;
                try {
                    levels = InventoryGrpcService.this.store.restock(this.lines);
                }
                catch (ArithmeticException ex) {
                    responseObserver.onError(
                            Status.OUT_OF_RANGE.withDescription("Quantité en stock trop grande").asRuntimeException());
                    return;
                }
                RestockSummary.Builder summary = RestockSummary.newBuilder()
                    .setLineCount(this.lines.size())
                    .setTotalUnits(this.lines.stream().mapToLong(Item::quantity).sum());
                levels.forEach((sku, quantity) -> summary.addLevels(level(sku, quantity)));
                responseObserver.onNext(summary.build());
                responseObserver.onCompleted();
            }
        };
    }

    private static String validate(String sku, int quantity) {
        if (sku.isBlank()) {
            return "La référence (sku) est obligatoire";
        }
        if (quantity <= 0) {
            return "La quantité doit être strictement positive pour " + sku.strip() + " (reçu " + quantity + ")";
        }
        return null;
    }

    private static StockLevel level(String sku, int quantity) {
        return StockLevel.newBuilder().setSku(sku).setQuantity(quantity).build();
    }

    private static RuntimeException invalid(String message) {
        return Status.INVALID_ARGUMENT.withDescription(message).asRuntimeException();
    }
}
