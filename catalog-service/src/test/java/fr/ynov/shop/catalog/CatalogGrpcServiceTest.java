package fr.ynov.shop.catalog;

import java.util.ArrayList;
import java.util.List;

import fr.ynov.shop.catalog.v1.CatalogServiceGrpc;
import fr.ynov.shop.catalog.v1.CatalogServiceGrpc.CatalogServiceBlockingStub;
import fr.ynov.shop.catalog.v1.Category;
import fr.ynov.shop.catalog.v1.GetProductRequest;
import fr.ynov.shop.catalog.v1.ListProductsRequest;
import fr.ynov.shop.catalog.v1.Product;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.grpc.test.autoconfigure.AutoConfigureTestGrpcTransport;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.grpc.client.GrpcChannelFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

/**
 * Tests d'intégration : contexte Spring complet, serveur gRPC en mémoire (in-process), aucun port réseau.
 */
@SpringBootTest
@AutoConfigureTestGrpcTransport
@ExtendWith(OutputCaptureExtension.class)
class CatalogGrpcServiceTest {

    @Autowired
    private GrpcChannelFactory channels;

    private CatalogServiceBlockingStub catalog;

    @BeforeEach
    void setUp() {
        this.catalog = CatalogServiceGrpc.newBlockingStub(this.channels.createChannel("default"));
    }

    @Test
    void getProductReturnsProductWithPriceInCents() {
        Product product = this.catalog.getProduct(GetProductRequest.newBuilder().setSku("BOOK-001").build());

        assertThat(product.getName()).isEqualTo("Clean Architecture");
        assertThat(product.getCategory()).isEqualTo(Category.CATEGORY_BOOK);
        assertThat(product.getPrice().getAmountMinor()).isEqualTo(3290);
        assertThat(product.getPrice().getCurrencyCode()).isEqualTo("EUR");
    }

    @Test
    void getProductUnknownSkuIsNotFound() {
        assertThatExceptionOfType(StatusRuntimeException.class)
            .isThrownBy(() -> this.catalog.getProduct(GetProductRequest.newBuilder().setSku("NOPE-404").build()))
            .satisfies((ex) -> assertThat(ex.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND));
    }

    @Test
    void getProductEmptySkuIsInvalidArgument() {
        assertThatExceptionOfType(StatusRuntimeException.class)
            .isThrownBy(() -> this.catalog.getProduct(GetProductRequest.newBuilder().setSku("  ").build()))
            .satisfies((ex) -> assertThat(ex.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
    }

    @Test
    void listProductsWithoutFilterStreamsAllProducts() {
        List<String> skus = skus(ListProductsRequest.getDefaultInstance());

        assertThat(skus).containsExactly("BOOK-001", "BOOK-002", "ELEC-001", "ELEC-002", "CLOT-001");
    }

    @Test
    void listProductsFilteredByCategory() {
        assertThat(skus(ListProductsRequest.newBuilder().setCategory(Category.CATEGORY_BOOK).build()))
            .containsExactly("BOOK-001", "BOOK-002");
        assertThat(skus(ListProductsRequest.newBuilder().setCategory(Category.CATEGORY_CLOTHING).build()))
            .containsExactly("CLOT-001");
    }

    @Test
    void listProductsUnknownCategoryIsInvalidArgument() {
        ListProductsRequest request = ListProductsRequest.newBuilder().setCategoryValue(42).build();
        assertThatExceptionOfType(StatusRuntimeException.class).isThrownBy(() -> skus(request))
            .satisfies((ex) -> assertThat(ex.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
    }

    @Test
    void everyCallIsLoggedWithMethodStatusAndDuration(CapturedOutput output) {
        this.catalog.getProduct(GetProductRequest.newBuilder().setSku("ELEC-001").build());
        assertThatExceptionOfType(StatusRuntimeException.class)
            .isThrownBy(() -> this.catalog.getProduct(GetProductRequest.newBuilder().setSku("X").build()));

        assertThat(output).containsPattern(
                "method=shop\\.catalog\\.v1\\.CatalogService/GetProduct status=OK duration=\\d+ms");
        assertThat(output).containsPattern(
                "method=shop\\.catalog\\.v1\\.CatalogService/GetProduct status=NOT_FOUND duration=\\d+ms");
    }

    private List<String> skus(ListProductsRequest request) {
        List<String> skus = new ArrayList<>();
        this.catalog.listProducts(request).forEachRemaining((p) -> skus.add(p.getSku()));
        return skus;
    }
}
