# Jalon 4 — Spark Structured Streaming et MongoDB

## Objectif

Consommer les événements Kafka en temps réel avec Spark Structured Streaming,
calculer les indicateurs de qualité de l'air et de chaleur, puis enregistrer
les alertes dans MongoDB.

## Architecture

Kafka (`weather-events`, `air-quality-events`)
→ Spark Structured Streaming
→ classification EAQI et chaleur
→ MongoDB

## Traitements réalisés

- calcul de l'EAQI horaire ;
- détection des alertes de pollution et de poussières ;
- détection des journées chaudes ;
- détection des vagues de chaleur d'au moins trois jours ;
- détection des épisodes combinés pollution + vague de chaleur ;
- écriture idempotente dans MongoDB.

## Collections MongoDB

- `morocco_air.alerts`
- `morocco_air.daily_heat`

## Lancement

```bash
docker compose \
  -f J3/docker-compose.yml \
  -f J4/docker-compose.yml \
  up spark-streaming
