# Contrat des messages Kafka — Jalon J3

## 1. Objectif

Ce document définit le format des événements envoyés dans Kafka par :

- le producteur Open-Meteo en direct ;
- le simulateur de rejeu des données historiques Bronze.

Les deux producteurs doivent respecter le même format afin que Spark Structured Streaming puisse 
traiter les événements sans dépendre de leur mode d’arrivée.

## 2. Topics Kafka

| Topic | Contenu | Partitions | Réplication | Clé Kafka |
|---|---|---:|---:|---|
| `weather-events` | Mesures météorologiques | 3 | 1 | `city` |
| `air-quality-events` | Mesures de qualité de l’air | 3 | 1 | `city` |

La clé Kafka est le nom de la ville. Elle garantit que les événements d’une même ville sont 
envoyés dans la même partition et conservent leur ordre.

Trois partitions offrent un parallélisme suffisant pour le traitement Spark, sans créer trop de 
partitions pour le volume du projet.

Le facteur de réplication est fixé à 1 car l’environnement local utilise un seul broker Kafka.

## 3. Structure commune

Chaque message contient les champs suivants :

| Champ | Type | Obligatoire | Description |
|---|---|---|---|
| `schema_version` | string | Oui | Version du contrat, actuellement `1.0` |
| `event_id` | string | Oui | Identifiant déterministe et unique de l’événement |
| `event_type` | string | Oui | `weather` ou `air_quality` |
| `event_time` | string ISO 8601 | Oui | Date et heure réelle de la mesure |
| `ingested_at` | string ISO 8601 | Oui | Date et heure d’envoi dans Kafka |
| `source` | string | Oui | Source de la donnée, `open-meteo` |
| `mode` | string | Oui | `live` ou `replay` |
| `city` | string | Oui | Ville concernée |
| `region` | string | Oui | Région administrative |
| `latitude` | number | Oui | Latitude de la ville |
| `longitude` | number | Oui | Longitude de la ville |
| `data` | object | Oui | Mesures météo ou qualité de l’air |

## 4. Identifiant de l’événement

L’identifiant est construit avec :

```text
source + event_type + city + event_time
```

Exemple :

```text
open-meteo:weather:Rabat:2024-06-01T14:00:00+01:00
```

Il doit rester identique si le même événement est rejoué plusieurs fois. Cela permettra à la 
couche J4 d’éviter les doublons.

## 5. Temps

`event_time` représente l’heure à laquelle la mesure correspond.

`ingested_at` représente l’heure à laquelle le message est envoyé dans Kafka.

Dans le cas du rejeu :

```text
event_time  = date historique originale
ingested_at = date actuelle du rejeu
```

Les dates doivent respecter le format ISO 8601 et inclure le fuseau horaire.

## 6. Message météo

Topic :

```text
weather-events
```

Clé Kafka :

```text
Rabat
```

Exemple :

```json
{
  "schema_version": "1.0",
  "event_id": "open-meteo:weather:Rabat:2024-06-01T14:00:00+01:00",
  "event_type": "weather",
  "event_time": "2024-06-01T14:00:00+01:00",
  "ingested_at": "2026-12-26T15:30:00Z",
  "source": "open-meteo",
  "mode": "replay",
  "city": "Rabat",
  "region": "Rabat-Salé-Kénitra",
  "latitude": 34.0209,
  "longitude": -6.8416,
  "data": {
    "temperature_2m": 31.2,
    "relative_humidity_2m": 42.0,
    "apparent_temperature": 32.1,
    "precipitation": 0.0,
    "wind_speed_10m": 12.4
  }
}
```

### Variables météo

| Variable | Type | Unité | Description |
|---|---|---|---|
| `temperature_2m` | number ou null | °C | Température à deux mètres |
| `relative_humidity_2m` | number ou null | % | Humidité relative |
| `apparent_temperature` | number ou null | °C | Température ressentie |
| `precipitation` | number ou null | mm | Précipitations |
| `wind_speed_10m` | number ou null | km/h | Vitesse du vent à dix mètres |

## 7. Message qualité de l’air

Topic :

```text
air-quality-events
```

Clé Kafka :

```text
Rabat
```

Exemple :

```json
{
  "schema_version": "1.0",
  "event_id": "open-meteo:air_quality:Rabat:2024-06-01T14:00:00+01:00",
  "event_type": "air_quality",
  "event_time": "2024-06-01T14:00:00+01:00",
  "ingested_at": "2026-12-26T15:30:00Z",
  "source": "open-meteo",
  "mode": "replay",
  "city": "Rabat",
  "region": "Rabat-Salé-Kénitra",
  "latitude": 34.0209,
  "longitude": -6.8416,
  "data": {
    "pm10": 31.2,
    "pm2_5": 18.4,
    "ozone": 72.5,
    "nitrogen_dioxide": 14.1
  }
}
```

### Variables de qualité de l’air

| Variable | Type | Unité | Description |
|---|---|---|---|
| `pm10` | number ou null | µg/m³ | Particules dont le diamètre est inférieur à 10 µm |
| `pm2_5` | number ou null | µg/m³ | Particules dont le diamètre est inférieur à 2,5 µm |
| `ozone` | number ou null | µg/m³ | Concentration d’ozone O₃ |
| `nitrogen_dioxide` | number ou null | µg/m³ | Concentration de dioxyde d’azote NO₂ |

## 8. Valeurs manquantes

Lorsqu’une mesure est absente, le champ doit rester présent avec la valeur `null`.

Exemple :

```json
{
  "pm10": 31.2,
  "pm2_5": null,
  "ozone": 72.5,
  "nitrogen_dioxide": 14.1
}
```

Le producteur ne doit pas inventer ou interpoler une valeur. Le traitement des valeurs manquantes 
appartient à la couche Silver ou au traitement Spark.

## 9. Responsabilités du producteur

Le producteur doit :

- respecter ce contrat ;
- produire un JSON valide ;
- utiliser le nom de la ville comme clé Kafka ;
- conserver l’heure originale dans `event_time` ;
- créer un `event_id` déterministe ;
- renseigner le mode `live` ou `replay` ;
- ne pas calculer l’EAQI ;
- ne pas détecter les alertes ;
- ne pas interpoler les valeurs manquantes.

Les calculs EAQI, les règles d’alerte et les traitements de qualité seront effectués par Spark 
Structured Streaming au Jalon J4.
