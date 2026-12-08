# TP gRPC — Spring Boot 4.2

Quatre projets Maven indépendants :

| Projet | Rôle | Port |
|---|---|---|
| `shop-proto` | Contrats `.proto` (common, catalog, inventory, order — package `shop.<domaine>.v1`) compilés en jar | — |
| `catalog-service` | Produits : `GetProduct` (unary), `ListProducts` (server streaming) | 9091 |
| `inventory-service` | Stock : `GetStock`, `Reserve`, `ReleaseReservation` (unary), `Restock` (client streaming) | 9092 |
| `order-service` | Commandes : `CreateOrder`, `GetOrder` (unary), `PlaceOrders` (bidi streaming) ; client des deux autres | 9093 |

Le support gRPC natif de Spring Boot 4.2 est utilisé : `spring-boot-starter-grpc-server` / `-client`,
`spring-boot-starter-grpc-server-test`.

## Build et tests

JDK 21 obligatoire (`java.version=21`) ; vérifiez `JAVA_HOME` si votre JDK par défaut est plus ancien.

```bash
(cd shop-proto && mvn install)        # à refaire après chaque modification d'un contrat
(cd catalog-service && mvn verify)
(cd inventory-service && mvn verify)
(cd order-service && mvn verify)
```

Les tests sont des tests d'intégration Spring Boot (`@SpringBootTest` + `@AutoConfigureTestGrpcTransport`) :
serveur et clients gRPC **in-process**, aucun port ouvert, aucun autre service démarré. Pour `order-service`,
catalog et inventory sont remplacés par des faux services gRPC (`FakeCatalogService`, `FakeInventoryService`)
servis par le même serveur in-process, et pilotables (latence, panne, réponse perdue).

## Lancement

```bash
java -jar catalog-service/target/catalog-service-1.0.0.jar
java -jar inventory-service/target/inventory-service-1.0.0.jar
java -jar order-service/target/order-service-1.0.0.jar
```

Configuration de `order-service` (surchargeable par `--propriété=…` ou variable d'environnement) :

| Propriété | Défaut | Rôle |
|---|---|---|
| `spring.grpc.client.channel.catalog.target` | `static://localhost:9091` | adresse du catalogue |
| `spring.grpc.client.channel.inventory.target` | `static://localhost:9092` | adresse de l'inventaire |
| `order.downstream.timeout` | `2s` | délai maximal de chaque appel vers un autre service |
| `order.downstream.reconnect-wait` | `250ms` | après un `UNAVAILABLE`, attente maximale d'une reconnexion avant de rejouer l'appel une fois |

## Recette

`./recette.sh` joue les scénarios 1 à 9 (services fraîchement démarrés ; nécessite `grpcurl`).

- **10** — arrêter le catalogue puis commander → `UNAVAILABLE`, message `catalog-service: service indisponible`.
- **11** — relancer le catalogue ralenti, puis commander → `DEADLINE_EXCEEDED` après ~2 s :
  ```bash
  java -jar catalog-service/target/catalog-service-1.0.0.jar --catalog.simulated-latency=3s
  grpcurl -plaintext -d '{"customer_id":"alice","lines":[{"sku":"BOOK-001","quantity":1}]}' \
    localhost:9093 shop.order.v1.OrderService/CreateOrder
  ```

Résultats obtenus : les 11 scénarios conformes (scénario 10 en ~0,3 s, scénario 11 en ~2,04 s).

## Choix de conception

- **Montants** : `Money { currency_code, amount_minor }` en centimes (`int64`). 155,70 € = `15570`.
- **Catégorie** : enum, `CATEGORY_UNSPECIFIED` = pas de filtre dans `ListProducts`.
- **Logs d'appels du catalogue** : `CallLoggingInterceptor` (`@GlobalServerInterceptor`) trace méthode, code et
  durée, y compris les appels annulés par le client ; aucune ligne dans le code métier.
- **Latence artificielle** : intercepteur séparé, inactif par défaut (`catalog.simulated-latency=0ms`).
- **Concurrence** : toutes les lectures-modifications du stock se font sous un même verrou ; testé avec 40
  réservations simultanées pour 5 unités → exactement 5 succès, stock 0.
- **Tout ou rien** : `Reserve` accepte toutes les lignes d'une commande en un seul appel et les réserve
  atomiquement. Les produits sont vérifiés auprès du catalogue *avant* toute réservation.
- **Réponse perdue** : si `Reserve` se termine sur un délai dépassé ou une panne, la réservation a peut-être été
  appliquée. `order-service` appelle alors `ReleaseReservation(orderId)`. `Reserve` est idempotent par référence
  (rejouable sans double débit) et une référence libérée ne peut plus être réservée (`ABORTED`) : cela couvre le
  cas où l'annulation arrive avant la réservation tardive.
- **Erreurs d'un autre service** : code d'origine conservé, message préfixé par le service en cause
  (`catalog-service: Produit inconnu : NOPE-404`) et trailer `x-error-source`. Dans `PlaceOrders`, l'erreur est
  un message `OrderError { code, message, source }` qui ne ferme pas le flux.
- **Délai** : chaque appel sortant a une deadline de `order.downstream.timeout`. La deadline du client entrant
  se propage aussi automatiquement : la plus courte des deux s'applique.
- **Reconnexion après une panne** : après l'arrêt du catalogue, le canal gRPC attend avant de se reconnecter
  (backoff exponentiel jusqu'à 2 min). Les appels échouent alors aussitôt en `UNAVAILABLE`, même une fois le
  catalogue revenu : sans correctif, le scénario 11 joué juste après le 10 renvoyait `UNAVAILABLE` au lieu de
  `DEADLINE_EXCEEDED`. Sur `UNAVAILABLE`, `order-service` relance donc la connexion et rejoue l'appel une fois si
  le canal est prêt en moins de `reconnect-wait`, sans jamais dépasser le budget de 2 s.
