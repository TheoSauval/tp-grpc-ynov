#!/usr/bin/env bash
# Recette (§8.2) : scénarios 1 à 9 sur les trois services démarrés dans leur état initial.
# Les scénarios 10 (catalogue arrêté) et 11 (catalogue lent) se jouent à la main : voir README.md.
set -uo pipefail

GRPCURL=${GRPCURL:-grpcurl}
CATALOG=${CATALOG:-localhost:9091}
INVENTORY=${INVENTORY:-localhost:9092}
ORDER=${ORDER:-localhost:9093}

call() { "$GRPCURL" -plaintext "$@"; }
step() { printf '\n=== %s\n' "$*"; }

step "1. Services exposés (réflexion, sans fournir les .proto)"
for target in "$CATALOG" "$INVENTORY" "$ORDER"; do
  echo "-- $target"; call "$target" list
done

step "2. Lister les livres (attendu : 2 produits)"
call -d '{"category":"CATEGORY_BOOK"}' "$CATALOG" shop.catalog.v1.CatalogService/ListProducts

step "3. Réapprovisionner ELEC-002 +5, +3 et NEW-001 +7 (attendu : 3 lignes, 15 unités, ELEC-002=8, NEW-001=7)"
call -d @ "$INVENTORY" shop.inventory.v1.InventoryService/Restock <<'EOF'
{"sku":"ELEC-002","quantity":5}
{"sku":"ELEC-002","quantity":3}
{"sku":"NEW-001","quantity":7}
EOF

step "4. Commander 2 x BOOK-001 + 1 x ELEC-001 (attendu : total 15570 centimes, BOOK-001 = 8)"
ORDER_JSON=$(call -d '{"customer_id":"alice","lines":[{"sku":"BOOK-001","quantity":2},{"sku":"ELEC-001","quantity":1}]}' \
  "$ORDER" shop.order.v1.OrderService/CreateOrder)
echo "$ORDER_JSON"
ORDER_ID=$(echo "$ORDER_JSON" | sed -n 's/.*"order_id": "\([^"]*\)".*/\1/p')
call -d '{"sku":"BOOK-001"}' "$INVENTORY" shop.inventory.v1.InventoryService/GetStock

step "5. Relire la commande $ORDER_ID (attendu : identique)"
READ_JSON=$(call -d "{\"order_id\":\"$ORDER_ID\"}" "$ORDER" shop.order.v1.OrderService/GetOrder)
if [ "$READ_JSON" = "$ORDER_JSON" ]; then echo "OK : commande identique"; else echo "KO : différente"; echo "$READ_JSON"; fi

step "6. Commander une référence inconnue (attendu : NOT_FOUND, source catalog-service)"
call -v -d '{"customer_id":"alice","lines":[{"sku":"NOPE-404","quantity":1}]}' \
  "$ORDER" shop.order.v1.OrderService/CreateOrder 2>&1 | grep -E 'x-error-source|Code:|Message:'

step "7. Commander 1 x BOOK-001 + 5 x BOOK-002 (attendu : FAILED_PRECONDITION, BOOK-001 toujours à 8)"
call -d '{"customer_id":"alice","lines":[{"sku":"BOOK-001","quantity":1},{"sku":"BOOK-002","quantity":5}]}' \
  "$ORDER" shop.order.v1.OrderService/CreateOrder
call -d '{"sku":"BOOK-001"}' "$INVENTORY" shop.inventory.v1.InventoryService/GetStock

step "8. Commander sans aucune ligne (attendu : INVALID_ARGUMENT)"
call -d '{"customer_id":"alice","lines":[]}' "$ORDER" shop.order.v1.OrderService/CreateOrder

step "9. Lot : valide, invalide, valide (attendu : succès, erreur, succès dans l'ordre)"
call -d @ "$ORDER" shop.order.v1.OrderService/PlaceOrders <<'EOF'
{"customer_id":"bob","client_reference":"lot-1","lines":[{"sku":"CLOT-001","quantity":1}]}
{"customer_id":"bob","client_reference":"lot-2","lines":[]}
{"customer_id":"bob","client_reference":"lot-3","lines":[{"sku":"BOOK-002","quantity":1}]}
EOF
