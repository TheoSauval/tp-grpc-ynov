package fr.ynov.shop.order;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import fr.ynov.shop.common.v1.SkuQuantity;
import fr.ynov.shop.order.v1.CreateOrderRequest;
import fr.ynov.shop.order.v1.GetOrderRequest;
import fr.ynov.shop.order.v1.Order;
import fr.ynov.shop.order.v1.OrderLine;
import fr.ynov.shop.order.v1.OrderServiceGrpc;
import fr.ynov.shop.order.v1.OrderServiceGrpc.OrderServiceBlockingStub;
import fr.ynov.shop.order.v1.OrderServiceGrpc.OrderServiceStub;
import fr.ynov.shop.order.v1.OrderStatus;
import fr.ynov.shop.order.v1.PlaceOrderResult;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.grpc.test.autoconfigure.AutoConfigureTestGrpcTransport;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.grpc.client.GrpcChannelFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

/**
 * Tests d'intégration d'order-service sans démarrer les autres services ni ouvrir de port : catalog et inventory
 * sont remplacés par des faux services gRPC servis par le même serveur in-process.
 */
@SpringBootTest(properties = "order.downstream.timeout=500ms")
@AutoConfigureTestGrpcTransport
class OrderGrpcServiceTest {

    @Autowired
    private GrpcChannelFactory channels;

    @Autowired
    private FakeCatalogService catalog;

    @Autowired
    private FakeInventoryService inventory;

    private OrderServiceBlockingStub orders;

    private OrderServiceStub asyncOrders;

    @BeforeEach
    void setUp() {
        this.catalog.reset();
        this.inventory.reset();
        ManagedChannel channel = this.channels.createChannel("default");
        this.orders = OrderServiceGrpc.newBlockingStub(channel);
        this.asyncOrders = OrderServiceGrpc.newStub(channel);
    }

    @Test
    void createOrderChecksCatalogReservesStockAndComputesAmounts() {
        Order order = this.orders.createOrder(order(line("BOOK-001", 2), line("ELEC-001", 1)));

        assertThat(order.getOrderId()).startsWith("ORD-");
        assertThat(order.getCustomerId()).isEqualTo("alice");
        assertThat(order.getStatus()).isEqualTo(OrderStatus.ORDER_STATUS_CONFIRMED);
        assertThat(order.hasCreatedAt()).isTrue();
        assertThat(order.getTotal().getAmountMinor()).isEqualTo(15570);
        assertThat(order.getTotal().getCurrencyCode()).isEqualTo("EUR");
        assertThat(order.getLinesList()).extracting(OrderLine::getProductName)
            .containsExactly("Clean Architecture", "Clavier mécanique");
        OrderLine first = order.getLines(0);
        assertThat(first.getUnitPrice().getAmountMinor()).isEqualTo(3290);
        assertThat(first.getLineTotal().getAmountMinor()).isEqualTo(6580);
        assertThat(order.getLinesList()).allSatisfy((l) -> assertThat(l.getReservationId()).isNotBlank());
        assertThat(this.inventory.stock("BOOK-001")).isEqualTo(8);
        assertThat(this.inventory.reserveCalls).containsExactly(order.getOrderId());
    }

    @Test
    void getOrderReturnsTheCreatedOrder() {
        Order created = this.orders.createOrder(order(line("BOOK-001", 1)));

        Order read = this.orders.getOrder(GetOrderRequest.newBuilder().setOrderId(created.getOrderId()).build());

        assertThat(read).isEqualTo(created);
    }

    @Test
    void getUnknownOrderIsNotFound() {
        assertError(() -> this.orders.getOrder(GetOrderRequest.newBuilder().setOrderId("ORD-NOPE").build()),
                Status.Code.NOT_FOUND, "order-service");
    }

    @Test
    void unknownProductIsNotFoundFromCatalogAndNothingIsReserved() {
        assertError(() -> this.orders.createOrder(order(line("BOOK-001", 1), line("NOPE-404", 1))),
                Status.Code.NOT_FOUND, "catalog-service");
        assertThat(this.inventory.reserveCalls).isEmpty();
    }

    @Test
    void insufficientStockIsFailedPreconditionFromInventoryAndNothingIsReserved() {
        assertError(() -> this.orders.createOrder(order(line("BOOK-001", 1), line("BOOK-002", 5))),
                Status.Code.FAILED_PRECONDITION, "inventory-service");
        assertThat(this.inventory.stock("BOOK-001")).isEqualTo(10);
        assertThat(this.inventory.stock("BOOK-002")).isEqualTo(3);
    }

    @Test
    void invalidOrdersAreRejectedBeforeCallingOtherServices() {
        assertError(() -> this.orders.createOrder(order()), Status.Code.INVALID_ARGUMENT, "order-service");
        assertError(() -> this.orders.createOrder(order(line("BOOK-001", 0))), Status.Code.INVALID_ARGUMENT,
                "order-service");
        assertError(() -> this.orders.createOrder(order(line(" ", 1))), Status.Code.INVALID_ARGUMENT,
                "order-service");
        assertError(() -> this.orders.createOrder(CreateOrderRequest.newBuilder().addLines(line("BOOK-001", 1)).build()),
                Status.Code.INVALID_ARGUMENT, "order-service");
        assertThat(this.inventory.reserveCalls).isEmpty();
    }

    @Test
    void placeOrdersStreamsOneResultPerOrderInOrderAndKeepsGoingAfterAnError() throws Exception {
        List<PlaceOrderResult> results = new CopyOnWriteArrayList<>();
        CompletableFuture<Void> done = new CompletableFuture<>();
        StreamObserver<CreateOrderRequest> requests = this.asyncOrders.placeOrders(new StreamObserver<>() {
            @Override
            public void onNext(PlaceOrderResult value) {
                results.add(value);
            }

            @Override
            public void onError(Throwable t) {
                done.completeExceptionally(t);
            }

            @Override
            public void onCompleted() {
                done.complete(null);
            }
        });
        requests.onNext(order(line("BOOK-001", 1)).toBuilder().setClientReference("a").build());
        requests.onNext(order().toBuilder().setClientReference("b").build());
        requests.onNext(order(line("ELEC-001", 1)).toBuilder().setClientReference("c").build());
        requests.onCompleted();
        done.get(5, TimeUnit.SECONDS);

        assertThat(results).extracting(PlaceOrderResult::getIndex).containsExactly(0, 1, 2);
        assertThat(results).extracting(PlaceOrderResult::getClientReference).containsExactly("a", "b", "c");
        assertThat(results).extracting(PlaceOrderResult::getResultCase)
            .containsExactly(PlaceOrderResult.ResultCase.ORDER, PlaceOrderResult.ResultCase.ERROR,
                    PlaceOrderResult.ResultCase.ORDER);
        assertThat(results.get(1).getError().getCode()).isEqualTo("INVALID_ARGUMENT");
        assertThat(results.get(1).getError().getSource()).isEqualTo("order-service");
    }

    @Test
    void unavailableCatalogIsReportedAsUnavailable() {
        this.catalog.failure = Status.UNAVAILABLE.withDescription("connexion refusée");

        assertError(() -> this.orders.createOrder(order(line("BOOK-001", 1))), Status.Code.UNAVAILABLE,
                "catalog-service");
    }

    @Test
    void slowCatalogIsCutAfterConfiguredTimeout() {
        this.catalog.delay = Duration.ofSeconds(3);

        long start = System.nanoTime();
        assertError(() -> this.orders.createOrder(order(line("BOOK-001", 1))), Status.Code.DEADLINE_EXCEEDED,
                "catalog-service");
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        assertThat(elapsedMs).isBetween(450L, 1500L);
        assertThat(this.inventory.reserveCalls).isEmpty();
    }

    @Test
    void reservationWhoseResponseIsLostIsCompensated() {
        this.inventory.delayAfterReserve = Duration.ofSeconds(2);

        assertError(() -> this.orders.createOrder(order(line("BOOK-001", 2))), Status.Code.DEADLINE_EXCEEDED,
                "inventory-service");

        assertThat(this.inventory.releaseCalls).hasSize(1).isEqualTo(this.inventory.reserveCalls);
        assertThat(this.inventory.stock("BOOK-001")).isEqualTo(10);
    }

    private static void assertError(ThrowingCallable call, Status.Code code, String source) {
        assertThatExceptionOfType(StatusRuntimeException.class).isThrownBy(call).satisfies((ex) -> {
            assertThat(ex.getStatus().getCode()).isEqualTo(code);
            assertThat(ex.getStatus().getDescription()).startsWith(source + ":");
            assertThat(ex.getTrailers().get(OrderException.ERROR_SOURCE_KEY)).isEqualTo(source);
        });
    }

    private static CreateOrderRequest order(SkuQuantity... lines) {
        return CreateOrderRequest.newBuilder().setCustomerId("alice").addAllLines(List.of(lines)).build();
    }

    private static SkuQuantity line(String sku, int quantity) {
        return SkuQuantity.newBuilder().setSku(sku).setQuantity(quantity).build();
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class FakeDownstreamServices {

        @Bean
        FakeCatalogService fakeCatalogService() {
            return new FakeCatalogService();
        }

        @Bean
        FakeInventoryService fakeInventoryService() {
            return new FakeInventoryService();
        }
    }
}
