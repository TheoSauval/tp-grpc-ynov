package fr.ynov.shop.catalog;

import fr.ynov.shop.catalog.v1.CatalogServiceGrpc;
import fr.ynov.shop.catalog.v1.Category;
import fr.ynov.shop.catalog.v1.GetProductRequest;
import fr.ynov.shop.catalog.v1.ListProductsRequest;
import fr.ynov.shop.catalog.v1.Product;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

import org.springframework.stereotype.Service;

@Service
public class CatalogGrpcService extends CatalogServiceGrpc.CatalogServiceImplBase {

    private final ProductRepository repository;

    public CatalogGrpcService(ProductRepository repository) {
        this.repository = repository;
    }

    @Override
    public void getProduct(GetProductRequest request, StreamObserver<Product> responseObserver) {
        String sku = request.getSku().strip();
        if (sku.isEmpty()) {
            responseObserver.onError(Status.INVALID_ARGUMENT
                    .withDescription("La référence produit (sku) est obligatoire")
                    .asRuntimeException());
            return;
        }
        this.repository.findBySku(sku).ifPresentOrElse((product) -> {
            responseObserver.onNext(product);
            responseObserver.onCompleted();
        }, () -> responseObserver.onError(
                Status.NOT_FOUND.withDescription("Produit inconnu : " + sku).asRuntimeException()));
    }

    @Override
    public void listProducts(ListProductsRequest request, StreamObserver<Product> responseObserver) {
        if (request.getCategory() == Category.UNRECOGNIZED) {
            responseObserver.onError(Status.INVALID_ARGUMENT
                    .withDescription("Catégorie inconnue : " + request.getCategoryValue())
                    .asRuntimeException());
            return;
        }
        ServerCallStreamObserver<Product> call = (ServerCallStreamObserver<Product>) responseObserver;
        for (Product product : this.repository.findAll(request.getCategory())) {
            if (call.isCancelled()) {
                return;
            }
            responseObserver.onNext(product);
        }
        responseObserver.onCompleted();
    }
}
