package fr.ynov.shop.order;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * @param timeout délai maximal d'un appel vers un autre service (2 s par défaut), reconnexion comprise
 * @param reconnectWait attente maximale d'une reconnexion après un UNAVAILABLE avant de rejouer l'appel une fois
 */
@ConfigurationProperties("order.downstream")
public record DownstreamProperties(@DefaultValue("2s") Duration timeout,
        @DefaultValue("250ms") Duration reconnectWait) {

    public DownstreamProperties {
        if (timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("order.downstream.timeout doit être strictement positif");
        }
        if (reconnectWait.isNegative()) {
            throw new IllegalArgumentException("order.downstream.reconnect-wait ne peut pas être négatif");
        }
    }
}
