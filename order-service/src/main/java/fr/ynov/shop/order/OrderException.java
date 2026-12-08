package fr.ynov.shop.order;

import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

/**
 * Échec du traitement d'une commande : code gRPC + service à l'origine de l'erreur.
 */
public class OrderException extends RuntimeException {

    public static final String ORDER_SERVICE = "order-service";

    public static final String CATALOG_SERVICE = "catalog-service";

    public static final String INVENTORY_SERVICE = "inventory-service";

    /** Trailer gRPC indiquant le service en cause. */
    public static final Metadata.Key<String> ERROR_SOURCE_KEY = Metadata.Key.of("x-error-source",
            Metadata.ASCII_STRING_MARSHALLER);

    private final Status.Code code;

    private final String source;

    public OrderException(Status.Code code, String source, String message) {
        super(message);
        this.code = code;
        this.source = source;
    }

    public static OrderException invalid(String message) {
        return new OrderException(Status.Code.INVALID_ARGUMENT, ORDER_SERVICE, message);
    }

    /** Erreur renvoyée par un autre service : le code d'origine est conservé. */
    public static OrderException fromDownstream(String service, StatusRuntimeException ex, String timeoutText) {
        Status status = ex.getStatus();
        String detail = switch (status.getCode()) {
            case DEADLINE_EXCEEDED -> "pas de réponse en moins de " + timeoutText;
            case UNAVAILABLE -> "service indisponible"
                    + (status.getDescription() != null ? " (" + status.getDescription() + ")" : "");
            default -> status.getDescription() != null ? status.getDescription() : status.getCode().name();
        };
        return new OrderException(status.getCode(), service, detail);
    }

    public Status.Code code() {
        return this.code;
    }

    public String source() {
        return this.source;
    }

    /** Message préfixé par le service en cause, ex. "catalog-service: Produit inconnu : X". */
    public String describe() {
        return this.source + ": " + getMessage();
    }

    public StatusRuntimeException toStatusException() {
        Metadata trailers = new Metadata();
        trailers.put(ERROR_SOURCE_KEY, this.source);
        return Status.fromCode(this.code).withDescription(describe()).asRuntimeException(trailers);
    }
}
