package fr.ynov.shop.order;

import java.time.Duration;
import java.util.Map;

import fr.ynov.shop.catalog.v1.CatalogServiceGrpc;
import fr.ynov.shop.catalog.v1.Category;
import fr.ynov.shop.catalog.v1.GetProductRequest;
import fr.ynov.shop.catalog.v1.Product;
import fr.ynov.shop.common.v1.Money;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

/** Faux catalogue (en mémoire) pilotable par les tests : latence, panne. */
class FakeCatalogService extends CatalogServiceGrpc.CatalogServiceImplBase {

    private final Map<String, Product> products = Map.of(
            "BOOK-001", product("BOOK-001", "Clean Architecture", Category.CATEGORY_BOOK, 3290),
            "BOOK-002", product("BOOK-002", "Designing Data-Intensive Applications", Category.CATEGORY_BOOK, 4590),
            "ELEC-001", product("ELEC-001", "Clavier mécanique", Category.CATEGORY_ELECTRONICS, 8990));

    volatile Duration delay = Duration.ZERO;

    volatile Status failure;

    void reset() {
        this.delay = Duration.ZERO;
        this.failure = null;
    }

    @Override
    public void getProduct(GetProductRequest request, StreamObserver<Product> responseObserver) {
        sleep(this.delay);
        if (this.failure != null) {
            responseObserver.onError(this.failure.asRuntimeException());
            return;
        }
        Product product = this.products.get(request.getSku());
        if (product == null) {
            responseObserver.onError(
                    Status.NOT_FOUND.withDescription("Produit inconnu : " + request.getSku()).asRuntimeException());
            return;
        }
        responseObserver.onNext(product);
        responseObserver.onCompleted();
    }

    static void sleep(Duration duration) {
        try {
            Thread.sleep(duration);
        }
        catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    private static Product product(String sku, String name, Category category, long cents) {
        return Product.newBuilder()
            .setSku(sku)
            .setName(name)
            .setCategory(category)
            .setPrice(Money.newBuilder().setCurrencyCode("EUR").setAmountMinor(cents))
            .build();
    }
}
