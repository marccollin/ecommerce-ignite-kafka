# Contexte du système

## Objectif
Backend d'un site de commerce électronique qui vend des millions d'articles par jour. Ce dépôt ne couvre que la **gestion du stock** : le reste du système est décrit plus bas pour situer le périmètre.

## Vue d'ensemble

```
Navigateur / App mobile
        │  HTTPS
        ▼
  Passerelle / BFF  ──► Catalogue, Panier, Paiement, Commandes, Utilisateurs…
        │  réseau privé
        ▼
  ┌───────────────┐   événement    ┌───────┐   1×/jour   ┌────────────────┐
  │ stock-service │ ─────────────► │ Kafka │ ──────────► │ batch-consumer │
  │ (Ignite, RAM) │  (via outbox)  └───────┘             └───────┬────────┘
  └───────▲───────┘                    ▲                         ▼
          │ init / reprise             │ rejeu                PostgreSQL
       loader ─────────────────────────┴──── lit ────────────────┘
```

## Ce que contient ce dépôt
| Module | Rôle |
|---|---|
| `stock-service` | **API interne** : vérifie et décrémente le stock en RAM (Ignite), publie un événement par vente. |
| `loader` | Remplit Ignite depuis la BD au premier démarrage, puis rejoue Kafka après une panne. |
| `batch-consumer` | Une fois par jour, applique les événements de la journée à PostgreSQL. |
| `data-importer` | Utilitaire : importe 100 000 produits de démonstration. |

## `stock-service` : une API interne
- Il n'est **jamais appelé par les navigateurs**. Seuls des services internes l'appellent, dans un réseau privé.
- Il ne connaît ni les clients, ni les paniers, ni les prix, ni le paiement.
- Il répond à une seule question : « puis-je retirer N unités de ce produit, et si oui, c'est fait ».
- Il n'a pas encore d'authentification : à ajouter (clé d'API ou jeton de service) et à protéger par le réseau.

## Ce qu'on trouverait dans un système complet (hors de ce dépôt)
- **Passerelle / BFF** : seul point d'entrée public. Authentification, limitation de débit, agrégation des appels.
- **Catalogue** : fiches produits, images, recherche (souvent Elasticsearch).
- **Panier** et **Commandes** : orchestrent l'achat et appellent `stock-service`.
- **Paiement** : intégration avec le fournisseur de paiement.
- **Utilisateurs / authentification**, **expédition**, **facturation**, **notifications**.
- **Observabilité** : métriques, journaux, traces.

## Cycle de vie d'une commande, du paiement à la livraison

### 0. Avant le paiement : réserver, pas vendue
Le stock est retiré **au moment où le client lance le paiement**, pas après. Sinon deux clients peuvent payer le dernier article.
1. La commande est créée avec l'état `EN_ATTENTE_PAIEMENT`.
2. Le service Commandes appelle `stock-service` : « réserve N unités », avec un identifiant de commande.
3. Si le stock est insuffisant, la commande est refusée tout de suite, sans toucher au paiement.
4. La réservation expire après un délai (par exemple 15 minutes) si le paiement n'aboutit pas.

> Dans le code actuel, `purchase()` retire le stock définitivement. Pour un vrai système, il faudrait ajouter **réserver**, **confirmer** et **libérer**.

### 1. Le client paie
Le service de **paiement** envoie la demande au fournisseur (Stripe, Adyen, etc.) avec une clé d'idempotence, pour qu'un clic en double ne débite pas deux fois. Le fournisseur répond de façon asynchrone par un **webhook**.

### 2. Paiement accepté
Le service de paiement publie `PaiementConfirmé`. Les autres services réagissent chacun de leur côté :

| Service | Action |
|---|---|
| **Commandes** | Passe la commande à `PAYÉE`. |
| **Stock** (`stock-service`) | Transforme la réservation en vente définitive et publie l'événement Kafka consommé par le batch. |
| **Expédition / entrepôt** | Crée la tâche de préparation, choisit l'entrepôt et le transporteur, génère l'étiquette. |
| **Facturation** | Émet la facture, calcule les taxes (TPS/TVQ, TVA…), l'archive (obligation légale). |
| **Notifications** | Envoie le courriel ou la notification de confirmation. |
| **Fidélité / analytique** | Met à jour les points et les statistiques de vente. |

Ces échanges passent par Kafka (ou un autre bus d'événements) : si un service est en panne, il rattrape les événements à son retour, et la commande n'est pas bloquée.

### 3. Paiement refusé ou expiré
`PaiementÉchoué` ou l'expiration de la réservation déclenche :
- la **libération du stock** (un événement inverse, qui remet les unités) ;
- la commande passe à `ANNULÉE` ;
- le client est prévenu et peut réessayer.

### 4. Préparation et expédition
1. L'entrepôt prépare le colis et le scanne : la commande passe à `EXPÉDIÉE`.
2. Le transporteur fournit un numéro de suivi, transmis au client.
3. À la livraison, le transporteur confirme : `LIVRÉE`.
4. Si l'article manque physiquement à l'entrepôt (le stock en RAM était faux), on corrige le stock, on propose un remplacement ou un remboursement partiel.

### 5. Après la livraison
- **Retour** : le client demande un retour, la marchandise revient à l'entrepôt, puis le **remboursement** est déclenché et le stock est **ré-incrémenté** (événement inverse dans Kafka, traité par le batch comme les ventes).
- **Annulation avant expédition** : même chose, sans retour physique.
- **Litige / rétrofacturation** : géré par le service de paiement.

### 6. Cohérence entre services : le pattern saga
Une commande touche plusieurs services, sans transaction globale possible. On utilise une **saga** : chaque étape a une **compensation**.

| Étape | Compensation si une étape suivante échoue |
|---|---|
| Réserver le stock | Libérer le stock |
| Débiter le client | Rembourser |
| Créer l'expédition | Annuler l'expédition |

Le service **Commandes** garde l'état de la saga et sait quoi défaire. Les mêmes précautions que dans ce dépôt s'appliquent à chaque service : **outbox** pour publier sans perte, et **idempotence** pour absorber les doublons.

### 7. Rapprochement
Chaque jour, un contrôle compare les ventes enregistrées, les paiements reçus et les expéditions. Un écart (ex. paiement sans commande) est signalé à une équipe.

## Choix de conception de ce dépôt
- **Double écriture** : le stock et l'événement sont écrits dans la même transaction Ignite (pattern outbox). Un relais publie ensuite vers Kafka, au moins une fois. Les doublons sont éliminés par l'identifiant d'événement.
- **Reprise** : les offsets Kafka sont sauvegardés en BD dans la même transaction que le stock. Si le batch échoue un vendredi soir, le prochain passage relit les mêmes messages (rétention Kafka de 7 jours).
- **Mise en production** : activer la persistance native d'Ignite, sécuriser l'accès à `stock-service` (réseau privé et clé d'API), et gérer les retours et annulations.

## Kafka : plusieurs brokers pour scaler et résister aux pannes
- Le topic `stock-events` est découpé en **6 partitions**, réparties sur les brokers : plus il y a de brokers, plus le débit d'écriture total augmente.
- Chaque partition est **copiée sur 3 brokers** (`replication-factor=3`). Avec `min.insync.replicas=2` et `acks=all` (utilisé par le relais), une vente n'est confirmée que si 2 copies l'ont reçue : la perte d'un broker n'entraîne ni perte ni arrêt.
- `docker-compose.yml` démarre un cluster de 3 brokers (ports 9092, 9094, 9096) ; les applications se connectent aux trois.
- Pour scaler la **lecture**, c'est le nombre de partitions qui compte. Le batch lit aujourd'hui toutes les partitions dans un seul processus ; avec de très gros volumes, on les lirait en parallèle.
