package fr.ynov.shop.inventory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.springframework.stereotype.Component;

/**
 * Stock en mémoire. Toutes les opérations qui lisent puis modifient le stock sont exécutées sous le même
 * verrou : deux réservations simultanées ne peuvent donc jamais produire un stock négatif, et une réservation
 * multi-lignes est atomique (tout ou rien).
 */
@Component
public class StockStore {

    private final Map<String, Integer> stock = new LinkedHashMap<>();

    private final Map<String, Reservation> reservationsByReference = new HashMap<>();

    /**
     * Références libérées. Une compensation (release) peut arriver avant la réservation qu'elle annule si
     * l'appelant a abandonné sur délai dépassé : la réservation tardive est alors refusée.
     */
    private final Set<String> releasedReferences = new HashSet<>();

    public StockStore() {
        this.stock.put("BOOK-001", 10);
        this.stock.put("BOOK-002", 3);
        this.stock.put("ELEC-001", 5);
        this.stock.put("ELEC-002", 0);
        this.stock.put("CLOT-001", 20);
    }

    public synchronized int quantity(String sku) {
        return this.stock.getOrDefault(sku, 0);
    }

    /**
     * Réserve toutes les lignes ou aucune.
     * @param reference clé d'idempotence (peut être vide : la réservation n'est alors pas rejouable)
     * @throws InsufficientStockException si une ligne ne peut pas être servie (rien n'est réservé)
     * @throws IllegalArgumentException si la référence a déjà servi pour une autre demande
     * @throws ReleasedReferenceException si la référence a déjà été libérée
     */
    public synchronized List<ReservedItem> reserve(String reference, List<Item> lines) {
        if (!reference.isEmpty()) {
            if (this.releasedReferences.contains(reference)) {
                throw new ReleasedReferenceException(reference);
            }
            Reservation existing = this.reservationsByReference.get(reference);
            if (existing != null) {
                if (!existing.requested().equals(lines)) {
                    throw new IllegalArgumentException(
                            "La référence " + reference + " a déjà été utilisée pour une autre réservation");
                }
                return existing.items();
            }
        }
        Map<String, Integer> needed = new LinkedHashMap<>();
        lines.forEach((line) -> needed.merge(line.sku(), line.quantity(), Math::addExact));
        needed.forEach((sku, quantity) -> {
            int available = quantity(sku);
            if (available < quantity) {
                throw new InsufficientStockException(sku, quantity, available);
            }
        });

        List<ReservedItem> items = new ArrayList<>(lines.size());
        for (Item line : lines) {
            int remaining = this.stock.merge(line.sku(), -line.quantity(), Integer::sum);
            items.add(new ReservedItem(line.sku(), line.quantity(), newReservationId(), remaining));
        }
        List<ReservedItem> result = List.copyOf(items);
        if (!reference.isEmpty()) {
            this.reservationsByReference.put(reference, new Reservation(List.copyOf(lines), result));
        }
        return result;
    }

    /** Annule la réservation associée à la référence ; renvoie le nombre de lignes libérées. */
    public synchronized int release(String reference) {
        this.releasedReferences.add(reference);
        Reservation reservation = this.reservationsByReference.remove(reference);
        if (reservation == null) {
            return 0;
        }
        reservation.items().forEach((item) -> this.stock.merge(item.sku(), item.quantity(), Math::addExact));
        return reservation.items().size();
    }

    /** Applique toutes les lignes en une fois et renvoie le niveau final de chaque référence concernée. */
    public synchronized Map<String, Integer> restock(List<Item> lines) {
        Map<String, Integer> levels = new LinkedHashMap<>();
        for (Item line : lines) {
            levels.put(line.sku(), this.stock.merge(line.sku(), line.quantity(), Math::addExact));
        }
        return levels;
    }

    private static String newReservationId() {
        return "RES-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
    }

    public record Item(String sku, int quantity) {
    }

    public record ReservedItem(String sku, int quantity, String reservationId, int remaining) {
    }

    private record Reservation(List<Item> requested, List<ReservedItem> items) {
    }

    public static class InsufficientStockException extends RuntimeException {

        InsufficientStockException(String sku, int requested, int available) {
            super("Stock insuffisant pour " + sku + " : demandé " + requested + ", disponible " + available);
        }
    }

    public static class ReleasedReferenceException extends RuntimeException {

        ReleasedReferenceException(String reference) {
            super("La réservation " + reference + " a été annulée et ne peut plus être effectuée");
        }
    }
}
