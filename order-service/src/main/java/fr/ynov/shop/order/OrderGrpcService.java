package fr.ynov.shop.order;

import fr.ynov.shop.order.v1.CreateOrderRequest;
import fr.ynov.shop.order.v1.GetOrderRequest;
import fr.ynov.shop.order.v1.Order;
import fr.ynov.shop.order.v1.OrderError;
import fr.ynov.shop.order.v1.OrderServiceGrpc;
import fr.ynov.shop.order.v1.PlaceOrderResult;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.stereotype.Service;

@Service
public class OrderGrpcService extends OrderServiceGrpc.OrderServiceImplBase {

    private static final Logger log = LoggerFactory.getLogger(OrderGrpcService.class);

    private final OrderProcessor processor;

    private final OrderRepository repository;

    public OrderGrpcService(OrderProcessor processor, OrderRepository repository) {
        this.processor = processor;
        this.repository = repository;
    }

    @Override
    public void createOrder(CreateOrderRequest request, StreamObserver<Order> responseObserver) {
        try {
            responseObserver.onNext(this.processor.create(request));
            responseObserver.onCompleted();
        }
        catch (RuntimeException ex) {
            responseObserver.onError(toOrderException(ex).toStatusException());
        }
    }

    @Override
    public void getOrder(GetOrderRequest request, StreamObserver<Order> responseObserver) {
        String orderId = request.getOrderId().strip();
        if (orderId.isEmpty()) {
            responseObserver.onError(OrderException.invalid("L'identifiant de commande est obligatoire")
                .toStatusException());
            return;
        }
        this.repository.findById(orderId).ifPresentOrElse((order) -> {
            responseObserver.onNext(order);
            responseObserver.onCompleted();
        }, () -> responseObserver.onError(new OrderException(Status.Code.NOT_FOUND, OrderException.ORDER_SERVICE,
                "Commande inconnue : " + orderId)
            .toStatusException()));
    }

    /**
     * Les messages d'un flux sont délivrés un par un (jamais en parallèle) : chaque commande est traitée puis son
     * résultat émis immédiatement, ce qui garantit l'ordre des réponses.
     */
    @Override
    public StreamObserver<CreateOrderRequest> placeOrders(StreamObserver<PlaceOrderResult> responseObserver) {
        return new StreamObserver<>() {

            private int index;

            @Override
            public void onNext(CreateOrderRequest request) {
                PlaceOrderResult.Builder result = PlaceOrderResult.newBuilder()
                    .setIndex(this.index++)
                    .setClientReference(request.getClientReference());
                try {
                    result.setOrder(OrderGrpcService.this.processor.create(request));
                }
                catch (RuntimeException ex) {
                    OrderException error = toOrderException(ex);
                    result.setError(OrderError.newBuilder()
                        .setCode(error.code().name())
                        .setMessage(error.describe())
                        .setSource(error.source()));
                }
                responseObserver.onNext(result.build());
            }

            @Override
            public void onError(Throwable t) {
                log.debug("Flux PlaceOrders interrompu par le client : {}", t.toString());
            }

            @Override
            public void onCompleted() {
                responseObserver.onCompleted();
            }
        };
    }

    private static OrderException toOrderException(RuntimeException ex) {
        if (ex instanceof OrderException orderException) {
            return orderException;
        }
        if (ex instanceof ArithmeticException) {
            return new OrderException(Status.Code.OUT_OF_RANGE, OrderException.ORDER_SERVICE,
                    "Montant de commande trop élevé");
        }
        log.error("Erreur inattendue lors du traitement d'une commande", ex);
        return new OrderException(Status.Code.INTERNAL, OrderException.ORDER_SERVICE, "Erreur interne");
    }
}
