package fr.ynov.shop.order;

import java.time.Instant;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import com.google.protobuf.Timestamp;
import fr.ynov.shop.catalog.v1.CatalogServiceGrpc.CatalogServiceBlockingStub;
import fr.ynov.shop.catalog.v1.GetProductRequest;
import fr.ynov.shop.catalog.v1.Product;
import fr.ynov.shop.common.v1.Money;
import fr.ynov.shop.common.v1.SkuQuantity;
import fr.ynov.shop.inventory.v1.InventoryServiceGrpc.InventoryServiceBlockingStub;
import fr.ynov.shop.inventory.v1.ReleaseReservationRequest;
import fr.ynov.shop.inventory.v1.ReserveRequest;
import fr.ynov.shop.inventory.v1.ReserveResponse;
import fr.ynov.shop.inventory.v1.ReservedLine;
import fr.ynov.shop.order.v1.CreateOrderRequest;
import fr.ynov.shop.order.v1.Order;
import fr.ynov.shop.order.v1.OrderLine;
import fr.ynov.shop.order.v1.OrderStatus;
import io.grpc.ConnectivityState;
import io.grpc.Context;
import io.grpc.Deadline;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.AbstractStub;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.stereotype.Component;

/**
 * Création d'une commande : validation, vérification des produits (catalogue), réservation atomique du stock
 * (inventaire), calcul des montants en centimes.
 */
@Component
public class OrderProcessor {

    private static final Logger log = LoggerFactory.getLogger(OrderProcessor.class);

    /** Codes pour lesquels on ne sait pas si la réservation a été appliquée : il faut compenser. */
    private static final Set<Status.Code> UNCERTAIN_OUTCOME = Set.of(Status.Code.DEADLINE_EXCEEDED,
            Status.Code.UNAVAILABLE, Status.Code.CANCELLED, Status.Code.UNKNOWN, Status.Code.INTERNAL);

    private final CatalogServiceBlockingStub catalog;

    private final InventoryServiceBlockingStub inventory;

    private final OrderRepository repository;

    private final DownstreamProperties downstream;

    public OrderProcessor(CatalogServiceBlockingStub catalog, InventoryServiceBlockingStub inventory,
            OrderRepository repository, DownstreamProperties downstream) {
        this.catalog = catalog;
        this.inventory = inventory;
        this.repository = repository;
        this.downstream = downstream;
    }

    public Order create(CreateOrderRequest request) {
        validate(request);
        // 1. Tous les produits doivent exister avant de toucher au stock.
        Map<String, Product> products = fetchProducts(request.getLinesList());
        String currency = commonCurrency(products);

        // 2. Réservation de toutes les lignes en un seul appel : tout ou rien.
        String orderId = "ORD-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12).toUpperCase();
        List<ReservedLine> reserved = reserve(orderId, request.getLinesList());

        // 3. Montants (entiers, en centimes).
        Order.Builder order = Order.newBuilder()
            .setOrderId(orderId)
            .setCustomerId(request.getCustomerId().strip())
            .setStatus(OrderStatus.ORDER_STATUS_CONFIRMED)
            .setCreatedAt(now());
        long total = 0;
        for (int i = 0; i < request.getLinesCount(); i++) {
            SkuQuantity line = request.getLines(i);
            Product product = products.get(line.getSku().strip());
            long unitPrice = product.getPrice().getAmountMinor();
            long lineTotal = Math.multiplyExact(unitPrice, (long) line.getQuantity());
            total = Math.addExact(total, lineTotal);
            order.addLines(OrderLine.newBuilder()
                .setSku(product.getSku())
                .setProductName(product.getName())
                .setQuantity(line.getQuantity())
                .setUnitPrice(money(currency, unitPrice))
                .setLineTotal(money(currency, lineTotal))
                .setReservationId(reserved.get(i).getReservationId()));
        }
        order.setTotal(money(currency, total));

        Order created = order.build();
        this.repository.save(created);
        return created;
    }

    private void validate(CreateOrderRequest request) {
        if (request.getCustomerId().isBlank()) {
            throw OrderException.invalid("Le client (customer_id) est obligatoire");
        }
        if (request.getLinesCount() == 0) {
            throw OrderException.invalid("La commande doit contenir au moins une ligne");
        }
        for (int i = 0; i < request.getLinesCount(); i++) {
            SkuQuantity line = request.getLines(i);
            if (line.getSku().isBlank()) {
                throw OrderException.invalid("Ligne " + (i + 1) + " : la référence (sku) est obligatoire");
            }
            if (line.getQuantity() <= 0) {
                throw OrderException.invalid("Ligne " + (i + 1) + " : la quantité doit être strictement positive");
            }
        }
    }

    private Map<String, Product> fetchProducts(List<SkuQuantity> lines) {
        Map<String, Product> products = new LinkedHashMap<>();
        for (SkuQuantity line : lines) {
            String sku = line.getSku().strip();
            if (!products.containsKey(sku)) {
                try {
                    GetProductRequest request = GetProductRequest.newBuilder().setSku(sku).build();
                    products.put(sku, invoke(this.catalog, (stub) -> stub.getProduct(request)));
                }
                catch (StatusRuntimeException ex) {
                    throw OrderException.fromDownstream(OrderException.CATALOG_SERVICE, ex, timeoutText());
                }
            }
        }
        return products;
    }

    private static String commonCurrency(Map<String, Product> products) {
        Set<String> currencies = new HashSet<>();
        products.values().forEach((p) -> currencies.add(p.getPrice().getCurrencyCode()));
        if (currencies.size() != 1) {
            throw new OrderException(Status.Code.FAILED_PRECONDITION, OrderException.ORDER_SERVICE,
                    "Les produits d'une commande doivent avoir la même devise : " + currencies);
        }
        return currencies.iterator().next();
    }

    private List<ReservedLine> reserve(String orderId, List<SkuQuantity> lines) {
        ReserveRequest request = ReserveRequest.newBuilder()
            .setReference(orderId)
            .addAllLines(lines.stream()
                .map((l) -> SkuQuantity.newBuilder().setSku(l.getSku().strip()).setQuantity(l.getQuantity()).build())
                .toList())
            .build();
        ReserveResponse response;
        try {
            // Rejouable sans risque : la réservation est idempotente par référence (orderId).
            response = invoke(this.inventory, (stub) -> stub.reserve(request));
        }
        catch (StatusRuntimeException ex) {
            if (UNCERTAIN_OUTCOME.contains(ex.getStatus().getCode())) {
                compensate(orderId);
            }
            throw OrderException.fromDownstream(OrderException.INVENTORY_SERVICE, ex, timeoutText());
        }
        if (response.getLinesCount() != lines.size()) {
            compensate(orderId);
            throw new OrderException(Status.Code.INTERNAL, OrderException.INVENTORY_SERVICE,
                    "Réponse de réservation incohérente");
        }
        return response.getLinesList();
    }

    /**
     * La réservation a peut-être été appliquée sans que la réponse nous parvienne : on l'annule (au mieux).
     * Exécuté hors du contexte de l'appel entrant, qui peut être déjà annulé ou expiré.
     */
    private void compensate(String orderId) {
        Context.ROOT.run(() -> {
            try {
                ReleaseReservationRequest request = ReleaseReservationRequest.newBuilder().setReference(orderId).build();
                int released = invoke(this.inventory, (stub) -> stub.releaseReservation(request)).getReleasedLines();
                log.info("Compensation de la commande {} : {} ligne(s) libérée(s)", orderId, released);
            }
            catch (StatusRuntimeException ex) {
                log.error("Impossible d'annuler la réservation de la commande {} : {}", orderId, ex.getStatus());
            }
        });
    }

    /**
     * Appel vers un autre service avec un budget total de {@code order.downstream.timeout}.
     * <p>
     * Après une panne, le canal gRPC attend avant de se reconnecter (backoff exponentiel, jusqu'à 2 min) et les
     * appels échouent aussitôt en UNAVAILABLE, même si le service est revenu. Sur UNAVAILABLE, on relance donc la
     * connexion et on attend brièvement qu'elle aboutisse, dans le même budget : si le canal redevient prêt,
     * l'appel est rejoué une fois ; sinon l'UNAVAILABLE est renvoyé.
     */
    private <S extends AbstractStub<S>, R> R invoke(S stub, Function<S, R> call) {
        Deadline deadline = Deadline.after(this.downstream.timeout().toNanos(), TimeUnit.NANOSECONDS);
        try {
            return call.apply(stub.withDeadline(deadline));
        }
        catch (StatusRuntimeException ex) {
            if (ex.getStatus().getCode() == Status.Code.UNAVAILABLE
                    && stub.getChannel() instanceof ManagedChannel channel && reconnect(channel, deadline)) {
                return call.apply(stub.withDeadline(deadline));
            }
            throw ex;
        }
    }

    /**
     * Relance la connexion et attend au plus {@code order.downstream.reconnect-wait} que le canal soit prêt. Le
     * canal reste en TRANSIENT_FAILURE pendant les tentatives : seul le succès (READY) est observable.
     */
    private boolean reconnect(ManagedChannel channel, Deadline deadline) {
        channel.resetConnectBackoff();
        Deadline limit = Deadline.after(this.downstream.reconnectWait().toNanos(), TimeUnit.NANOSECONDS)
            .minimum(deadline);
        ConnectivityState state = channel.getState(true);
        while (state != ConnectivityState.READY) {
            if (state == ConnectivityState.SHUTDOWN || limit.isExpired()) {
                return false;
            }
            CountDownLatch changed = new CountDownLatch(1);
            channel.notifyWhenStateChanged(state, changed::countDown);
            try {
                changed.await(limit.timeRemaining(TimeUnit.NANOSECONDS), TimeUnit.NANOSECONDS);
            }
            catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                return false;
            }
            state = channel.getState(false);
        }
        return true;
    }

    private String timeoutText() {
        return this.downstream.timeout().toMillis() + " ms";
    }

    private static Money money(String currency, long amountMinor) {
        return Money.newBuilder().setCurrencyCode(currency).setAmountMinor(amountMinor).build();
    }

    private static Timestamp now() {
        Instant now = Instant.now();
        return Timestamp.newBuilder().setSeconds(now.getEpochSecond()).setNanos(now.getNano()).build();
    }
}
