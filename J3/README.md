# Jalon 3 — Ingestion temps réel avec Kafka

## Objectif

Ce jalon met en place l’ingestion des données météorologiques et de qualité de l’air dans Kafka.

Deux modes de production sont disponibles :

- `live` : collecte actuelle depuis les API Open-Meteo ;
- `replay` : rejeu contrôlé des données historiques Bronze du Jalon 2.

Les deux modes produisent le même format JSON, documenté dans `docs/message_contract.md`.

## Architecture

```text
Open-Meteo en direct
        |
        v
live_producer.py
        |
        v
      Kafka
        |
        +--> weather-events
        |
        +--> air-quality-events


Données Bronze du J2
        |
        v
replay_producer.py
        |
        v
      Kafka
```

## Topics Kafka

| Topic | Contenu | Partitions | Réplication | Clé |
|---|---|---:|---:|---|
| `weather-events` | Mesures météorologiques | 3 | 1 | Ville |
| `air-quality-events` | Mesures de qualité de l’air | 3 | 1 | Ville |

La clé est le nom de la ville afin que les événements d’une même ville soient dirigés vers la même partition.

Trois partitions permettent le traitement parallèle des événements. Le facteur de réplication est fixé à 1, car l’environnement local contient un seul broker Kafka.

## Démarrage de Kafka

Depuis le dossier `J3` :

```bash
docker compose up -d broker
```

Vérifier son état :

```bash
docker compose ps
```

Créer ou vérifier les topics :

```bash
./scripts/create_topics.sh
```

## Producteur Open-Meteo en direct

Construire son image :

```bash
docker compose --profile producer build live-producer
```

Effectuer une seule collecte :

```bash
docker compose --profile producer run --rm live-producer
```

Une collecte produit normalement :

```text
12 villes × 2 types de données = 24 messages
```

Pour lancer une collecte continue toutes les cinq minutes :

```bash
docker compose --profile producer run --rm live-producer \
  python live_producer.py \
  --interval 300
```

Arrêter la collecte continue avec `Ctrl + C`.

## Simulateur de rejeu

Le simulateur lit en lecture seule les fichiers suivants :

```text
J3/data/bronze/meteo/
J3/data/bronze/air/
J3/data/bronze/reference/villes.csv```

Le test par défaut rejoue 20 événements à 10 événements par seconde :

```bash
docker compose --profile replay run --rm replay-producer
```

Le débit et le nombre d’événements peuvent être modifiés :

```bash
docker compose --profile replay run --rm replay-producer \
  python replay_producer.py \
  --events-per-second 100 \
  --limit 1000
```

Pour rejouer toutes les données :

```bash
docker compose --profile replay run --rm replay-producer \
  python replay_producer.py \
  --events-per-second 100 \
  --limit 0
```

## Volumétrie historique disponible

Les fichiers Bronze contiennent :

| Données | Événements |
|---|---:|
| Météo | 35 136 |
| Qualité de l’air | 35 136 |
| Total | 70 272 |

## Résultats mesurés

### Collecte en direct

```text
Messages préparés : 24
Messages non livrés : 0
```

Un message météo et un message de qualité de l’air ont été relus depuis Kafka et vérifiés par rapport au contrat d’interface.

### Petit test de rejeu

```text
Événements rejoués : 20
Durée : 2,00 secondes
Débit mesuré : 9,99 événements/s
Messages non livrés : 0
Erreurs de livraison : 0
```

### Test de débit

```text
Événements rejoués : 1 000
Durée : 10,00 secondes
Débit demandé : 100 événements/s
Débit mesuré : 99,99 événements/s
Messages non livrés : 0
Erreurs de livraison : 0
```

## Contrat des événements

Les messages contiennent notamment :

- un identifiant déterministe ;
- l’heure originale de la mesure ;
- l’heure d’ingestion dans Kafka ;
- le mode `live` ou `replay` ;
- la ville, la région et les coordonnées ;
- les mesures météo ou les polluants.

Le producteur ne calcule ni EAQI ni alerte. Ces traitements seront réalisés par Spark Structured Streaming lors du jalon suivant.

Le contrat complet est disponible dans `docs/message_contract.md`.

## Arrêt

Pour arrêter Kafka sans supprimer son conteneur :

```bash
docker compose stop
```
