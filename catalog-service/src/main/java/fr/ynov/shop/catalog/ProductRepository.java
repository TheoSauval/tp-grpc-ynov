package fr.ynov.shop.catalog;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import fr.ynov.shop.catalog.v1.Category;
import fr.ynov.shop.catalog.v1.Product;
import fr.ynov.shop.common.v1.Money;

import org.springframework.stereotype.Repository;

/**
 * Référentiel des produits, en mémoire et en lecture seule.
 */
@Repository
public class ProductRepository {

    private final Map<String, Product> products;

    private final List<Product> ordered;

    public ProductRepository() {
        Map<String, Product> data = new LinkedHashMap<>();
        add(data, "BOOK-001", "Clean Architecture", "Robert C. Martin", Category.CATEGORY_BOOK, 3290);
        add(data, "BOOK-002", "Designing Data-Intensive Applications", "Martin Kleppmann",
                Category.CATEGORY_BOOK, 4590);
        add(data, "ELEC-001", "Clavier mécanique", "Clavier mécanique switches tactiles",
                Category.CATEGORY_ELECTRONICS, 8990);
        add(data, "ELEC-002", "Souris sans fil", "Souris sans fil ergonomique", Category.CATEGORY_ELECTRONICS,
                2990);
        add(data, "CLOT-001", "Sweat gRPC", "Sweat à capuche gRPC", Category.CATEGORY_CLOTHING, 3900);
        this.products = Map.copyOf(data);
        this.ordered = List.copyOf(data.values());
    }

    private static void add(Map<String, Product> data, String sku, String name, String description,
            Category category, long priceCents) {
        data.put(sku, Product.newBuilder()
                .setSku(sku)
                .setName(name)
                .setDescription(description)
                .setCategory(category)
                .setPrice(Money.newBuilder().setCurrencyCode("EUR").setAmountMinor(priceCents))
                .build());
    }

    public Optional<Product> findBySku(String sku) {
        return Optional.ofNullable(this.products.get(sku));
    }

    /** Tous les produits (catégorie {@code CATEGORY_UNSPECIFIED}) ou ceux de la catégorie donnée. */
    public List<Product> findAll(Category category) {
        if (category == Category.CATEGORY_UNSPECIFIED) {
            return this.ordered;
        }
        return this.ordered.stream().filter((p) -> p.getCategory() == category).toList();
    }
}
