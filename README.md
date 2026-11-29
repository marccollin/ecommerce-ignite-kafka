# E-commerce : Apache Ignite + Kafka + PostgreSQL

> Contexte global du système (rôle de `stock-service`, services voisins, cycle de vie d'une commande) : voir [CONTEXTE.md](CONTEXTE.md).

Stock en RAM (Ignite), évènements dans Kafka, persistance quotidienne en BD.

## Modules
| Module | Rôle |
|---|---|
| `stock-service` | API interne (appelée par la passerelle, jamais par les navigateurs) : REST + nœud serveur Ignite. Achat = transaction Ignite (stock + outbox). `OutboxRelay` publie vers Kafka. |
| `loader` | Initialisation / reprise : charge la BD dans Ignite puis rejoue Kafka depuis les derniers offsets du batch. |
| `batch-consumer` | Une fois par jour : lit Kafka, déduplique, met à jour la BD, avance les offsets (même transaction). |
| `data-importer` | Importe 100 000 produits Open Food Facts (streaming, `--import.limit=N`, `--import.source=<url|fichier>`) dans `product` + `product_stock` (stock aléatoire 1–1000). |
| `common`, `persistence` | Évènement, config Ignite, lecteur Kafka ; entités/repositories Spring Data JPA + Flyway. |

## Double écriture : pattern outbox
`purchase()` écrit stock **et** évènement (cache `outbox`) dans la même transaction Ignite : aucune
fenêtre où l'un existe sans l'autre. Le relais publie ensuite vers Kafka (`acks=all`, idempotent) et
supprime l'entrée après l'ack → au moins une fois ; les doublons sont éliminés par `processed_event`.
Production : activer la persistance native Ignite (ou garder `backups >= 1`) pour que l'outbox survive à un redémarrage complet.

## Rétention / panne du batch
Les offsets sont sauvegardés en BD dans la même transaction que le stock. Batch en échec = rien de commité,
le prochain run relit les mêmes messages (rétention Kafka 7 jours).

## Essai local
```
docker compose up -d   # Postgres + cluster Kafka de 3 brokers
./gradlew build -x test
java -jar batch-consumer/build/libs/batch-consumer-0.1.0.jar --shop.batch.run-on-start=true   # crée le schéma
docker compose exec postgres psql -U shop -d shop -c "insert into product_stock values ('SKU-1',1000)"
ARGS=$(grep -v '^$' ignite-jvm.args | tr '\n' ' ')
java $ARGS -jar stock-service/build/libs/stock-service-0.1.0.jar &
java $ARGS -jar loader/build/libs/loader-0.1.0.jar
curl -XPOST localhost:8080/products/SKU-1/purchase -H 'Content-Type: application/json' -d '{"quantity":10}'
java -jar batch-consumer/build/libs/batch-consumer-0.1.0.jar --shop.batch.run-on-start=true
```
Ignite 2.x sur Java 17+ exige les options de `ignite-jvm.args`. Le module `batch-consumer` n'embarque pas Ignite.
