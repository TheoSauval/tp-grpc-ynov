package fr.ynov.shop.inventory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import fr.ynov.shop.common.v1.SkuQuantity;
import fr.ynov.shop.inventory.v1.GetStockRequest;
import fr.ynov.shop.inventory.v1.InventoryServiceGrpc;
import fr.ynov.shop.inventory.v1.InventoryServiceGrpc.InventoryServiceBlockingStub;
import fr.ynov.shop.inventory.v1.InventoryServiceGrpc.InventoryServiceStub;
import fr.ynov.shop.inventory.v1.ReleaseReservationRequest;
import fr.ynov.shop.inventory.v1.ReserveRequest;
import fr.ynov.shop.inventory.v1.ReserveResponse;
import fr.ynov.shop.inventory.v1.RestockLine;
import fr.ynov.shop.inventory.v1.RestockSummary;
import fr.ynov.shop.inventory.v1.StockLevel;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.assertj.core.groups.Tuple;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;



import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.grpc.test.autoconfigure.AutoConfigureTestGrpcTransport;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.grpc.client.GrpcChannelFactory;
import org.springframework.test.annotation.DirtiesContext;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

/**
 * Tests d'intégration : serveur gRPC en mémoire (in-process), aucun port réseau. Contexte recréé après chaque
 * test pour repartir du stock initial.
 */
@SpringBootTest
@AutoConfigureTestGrpcTransport
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class InventoryGrpcServiceTest {

    @Autowired
    private GrpcChannelFactory channels;

    private InventoryServiceBlockingStub inventory;

    private InventoryServiceStub asyncInventory;

    @BeforeEach
    void setUp() {
        ManagedChannel channel = this.channels.createChannel("default");
        this.inventory = InventoryServiceGrpc.newBlockingStub(channel);
        this.asyncInventory = InventoryServiceGrpc.newStub(channel);
    }

    @Test
    void getStockReturnsQuantityAndZeroForUnknownSku() {
        assertThat(stock("BOOK-001")).isEqualTo(10);
        assertThat(stock("ELEC-002")).isZero();
        assertThat(stock("UNKNOWN-1")).isZero();
    }

    @Test
    void reserveDecrementsStockAndReturnsReservationIdAndRemaining() {
        ReserveResponse response = this.inventory.reserve(reserve("", line("BOOK-001", 2)));

        assertThat(response.getLinesList()).singleElement().satisfies((line) -> {
            assertThat(line.getReservationId()).startsWith("RES-");
            assertThat(line.getRemainingQuantity()).isEqualTo(8);
        });
        assertThat(stock("BOOK-001")).isEqualTo(8);
    }

    @Test
    void reserveMoreThanAvailableIsFailedPrecondition() {
        assertCode(() -> this.inventory.reserve(reserve("", line("BOOK-002", 4))), Status.Code.FAILED_PRECONDITION);
        assertThat(stock("BOOK-002")).isEqualTo(3);
    }

    @Test
    void reserveIsAllOrNothing() {
        assertCode(() -> this.inventory.reserve(reserve("", line("BOOK-001", 1), line("BOOK-002", 5))),
                Status.Code.FAILED_PRECONDITION);

        assertThat(stock("BOOK-001")).isEqualTo(10);
        assertThat(stock("BOOK-002")).isEqualTo(3);
    }

    @Test
    void reserveDuplicateLinesAreCheckedTogether() {
        assertCode(() -> this.inventory.reserve(reserve("", line("BOOK-002", 2), line("BOOK-002", 2))),
                Status.Code.FAILED_PRECONDITION);
        assertThat(stock("BOOK-002")).isEqualTo(3);
    }

    @Test
    void incoherentReservationsAreInvalidArgument() {
        assertCode(() -> this.inventory.reserve(reserve("")), Status.Code.INVALID_ARGUMENT);
        assertCode(() -> this.inventory.reserve(reserve("", line("", 1))), Status.Code.INVALID_ARGUMENT);
        assertCode(() -> this.inventory.reserve(reserve("", line("BOOK-001", 0))), Status.Code.INVALID_ARGUMENT);
        assertCode(() -> this.inventory.reserve(reserve("", line("BOOK-001", -3))), Status.Code.INVALID_ARGUMENT);
        assertThat(stock("BOOK-001")).isEqualTo(10);
    }

    @Test
    void reserveIsIdempotentPerReferenceAndCanBeReleased() {
        ReserveResponse first = this.inventory.reserve(reserve("ORD-1", line("CLOT-001", 5)));
        ReserveResponse replay = this.inventory.reserve(reserve("ORD-1", line("CLOT-001", 5)));
        assertThat(replay).isEqualTo(first);
        assertThat(stock("CLOT-001")).isEqualTo(15);

        assertCode(() -> this.inventory.reserve(reserve("ORD-1", line("CLOT-001", 1))),
                Status.Code.INVALID_ARGUMENT);

        var released = this.inventory
            .releaseReservation(ReleaseReservationRequest.newBuilder().setReference("ORD-1").build());
        assertThat(released.getReleasedLines()).isEqualTo(1);
        assertThat(stock("CLOT-001")).isEqualTo(20);
        assertThat(this.inventory
            .releaseReservation(ReleaseReservationRequest.newBuilder().setReference("ORD-1").build())
            .getReleasedLines()).isZero();
    }

    @Test
    void lateReservationAfterReleaseIsAborted() {
        // Compensation reçue avant la réservation (l'appelant a abandonné sur délai dépassé).
        this.inventory.releaseReservation(ReleaseReservationRequest.newBuilder().setReference("ORD-2").build());

        assertCode(() -> this.inventory.reserve(reserve("ORD-2", line("BOOK-001", 1))), Status.Code.ABORTED);
        assertThat(stock("BOOK-001")).isEqualTo(10);
    }

    @Test
    void concurrentReservationsNeverMakeStockNegative() throws Exception {
        int clients = 40;
        ExecutorService pool = Executors.newFixedThreadPool(clients);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Boolean>> results = new ArrayList<>();
        try {
            for (int i = 0; i < clients; i++) {
                results.add(pool.submit(() -> {
                    start.await();
                    try {
                        this.inventory.reserve(reserve("", line("ELEC-001", 1)));
                        return true;
                    }
                    catch (StatusRuntimeException ex) {
                        assertThat(ex.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
                        return false;
                    }
                }));
            }
            start.countDown();
            int successes = 0;
            for (Future<Boolean> result : results) {
                successes += result.get(10, TimeUnit.SECONDS) ? 1 : 0;
            }
            assertThat(successes).isEqualTo(5);
            assertThat(stock("ELEC-001")).isZero();
        }
        finally {
            pool.shutdownNow();
        }
    }

    @Test
    void restockStreamReturnsSummary() throws Exception {
        RestockSummary summary = restock(restockLine("ELEC-002", 5), restockLine("ELEC-002", 3),
                restockLine("NEW-001", 7))
            .get(5, TimeUnit.SECONDS);

        assertThat(summary.getLineCount()).isEqualTo(3);
        assertThat(summary.getTotalUnits()).isEqualTo(15);
        assertThat(summary.getLevelsList()).extracting(StockLevel::getSku, StockLevel::getQuantity)
            .containsExactly(Tuple.tuple("ELEC-002", 8),
                    Tuple.tuple("NEW-001", 7));
        assertThat(stock("NEW-001")).isEqualTo(7);
    }

    @Test
    void restockWithInvalidLineIsRejectedAndNothingIsApplied() {
        CompletableFuture<RestockSummary> result = restock(restockLine("ELEC-002", 5), restockLine("ELEC-001", -1));

        assertThat(result).failsWithin(5, TimeUnit.SECONDS)
            .withThrowableThat()
            .havingCause()
            .isInstanceOfSatisfying(StatusRuntimeException.class,
                    (ex) -> assertThat(ex.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
        assertThat(stock("ELEC-002")).isZero();
    }

    private CompletableFuture<RestockSummary> restock(RestockLine... lines) {
        CompletableFuture<RestockSummary> result = new CompletableFuture<>();
        StreamObserver<RestockLine> requests = this.asyncInventory.restock(new StreamObserver<>() {
            @Override
            public void onNext(RestockSummary value) {
                result.complete(value);
            }

            @Override
            public void onError(Throwable t) {
                result.completeExceptionally(t);
            }

            @Override
            public void onCompleted() {
            }
        });
        for (RestockLine line : lines) {
            requests.onNext(line);
        }
        requests.onCompleted();
        return result;
    }

    private int stock(String sku) {
        return this.inventory.getStock(GetStockRequest.newBuilder().setSku(sku).build()).getQuantity();
    }

    private static void assertCode(ThrowingCallable call, Status.Code code) {
        assertThatExceptionOfType(StatusRuntimeException.class).isThrownBy(call)
            .satisfies((ex) -> assertThat(ex.getStatus().getCode()).isEqualTo(code));
    }

    private static ReserveRequest reserve(String reference, SkuQuantity... lines) {
        return ReserveRequest.newBuilder().setReference(reference).addAllLines(List.of(lines)).build();
    }

    private static SkuQuantity line(String sku, int quantity) {
        return SkuQuantity.newBuilder().setSku(sku).setQuantity(quantity).build();
    }

    private static RestockLine restockLine(String sku, int quantity) {
        return RestockLine.newBuilder().setSku(sku).setQuantity(quantity).build();
    }
}
