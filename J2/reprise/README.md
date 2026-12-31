# Jalon 2 - Version PySpark et Delta Lake

Ce dossier contient la version finale du pipeline batch J2 : ingestion historique
en Bronze, preparation Silver et controles de qualite. Il reprend l'architecture
Lakehouse annoncee dans le rapport J1.

## Fichiers a examiner pour l'evaluation

| Element | Contenu |
|---|---|
| [rapport_j2.pdf](rapport_j2.pdf) | Rapport academique, architecture, methode et resultats |
| [pipeline.py](pipeline.py) | Script autonome : Spark/Delta, inventaire, Bronze, Silver et controles |
| [requirements.lock.txt](requirements.lock.txt) | Versions exactes des dependances Python |
| [reports/batch_latest.json](reports/batch_latest.json) | Bilan global des quatre jeux traites |
| [reports/source_inventory.json](reports/source_inventory.json) | Entrees, schemas sources, empreintes et referentiels |
| [reports/j1_weather_2021_2025.json](reports/j1_weather_2021_2025.json) | Schema Silver et controles de l'historique meteo |
| [reports/j1_air_recent.json](reports/j1_air_recent.json) | Schema Silver et controles de l'air recent |
| [reports/j2_weather_summer_2024.json](reports/j2_weather_summer_2024.json) | Schema Silver et controles meteo ete 2024 |
| [reports/j2_air_summer_2024.json](reports/j2_air_summer_2024.json) | Schema Silver et controles air ete 2024 |

Les notebooks et les anciens fichiers Parquet dans `../J2_Big_Data/` constituent
le prototype initial pandas. Les resultats Delta presentes pour J2 sont ceux du
pipeline de ce dossier, et non les anciens exports Parquet du prototype.

## Resultats documentes

| Jeu | Bronze | Silver | Quarantaine |
|---|---:|---:|---:|
| Meteo J1 2021-2025 | 525 888 | 525 888 | 0 |
| Air recent J1 | 2 304 | 2 304 | 0 |
| Meteo ete 2024 | 35 136 | 35 136 | 0 |
| Air ete 2024 | 35 136 | 35 136 | 0 |
| **Total** | **598 464** | **598 464** | **0** |

Chaque jeu couvre 12 villes. Les controles documentes ne relevent ni rupture du
pas horaire ni doublon exact supprime. Le total additionne quatre jeux distincts ;
la meteo de l'ete 2024 recouvre une partie de l'historique meteo J1.

## Sources deja presentes dans le depot

- Archive J1 : `../../J1/J1_Big_Data/results_Jalon1.zip`.
- Lots complementaires J2 : `../J2_Big_Data/data/bronze/` (meteo, air,
  referentiel des villes et manifeste).

Le script utilise ces emplacements du depot. Aucun appel API n'est necessaire pour
rejouer le batch. Les sources J1/J2 sont conservees et copiees dans un dossier de
travail avant ingestion. Les fins de ligne LF sont fixees par `.gitattributes`
pour stabiliser les empreintes des fichiers texte entre environnements.
Le rapport PDF decrit l'execution locale validee ; pour les chemins et commandes
propres a ce depot, suivre les instructions ci-dessous.

## Reproduire sous Windows PowerShell

Prerequis : Git, Python 3.11 et Java 21 disponible dans `JAVA_HOME` ou le PATH.
La configuration validee utilise PySpark 4.2.0 et Delta Lake 4.5.0, en `local[2]`
avec 1 Go pour le driver. Sous Windows, l'environnement valide disposait egalement
des utilitaires Hadoop natifs dans `HADOOP_HOME/bin` ; leur disponibilite peut etre
necessaire selon la configuration locale. L'environnement `.venv` et ces outils
systeme ne sont pas distribues dans le depot.

Depuis la racine du depot :

```powershell
cd J2/reprise
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.lock.txt
.\.venv\Scripts\python.exe pipeline.py --inventory-only
.\.venv\Scripts\python.exe pipeline.py
```

L'installation des dependances et le premier chargement des JAR Delta necessitent
Internet. Jupyter, Docker, Kafka, MongoDB et Airflow ne sont pas requis pour ce batch.

Pour ne traiter qu'un jeu :

```powershell
.\.venv\Scripts\python.exe pipeline.py --dataset j1_air_recent
```

Le parametre `--project-dir` designe la racine du depot, celle contenant `J1/` et
`J2/`. Par defaut, elle est deduite de l'emplacement de `pipeline.py`.

## Sorties generees localement

```text
data/
  sources/
  lakehouse/
    bronze/<dataset_id>/
    silver/<dataset_id>/
    quarantine/<dataset_id>/
```

Ces sorties et `.venv/` sont ignorees par Git. Chaque table Delta contient des
Parquet et un journal `_delta_log`. Il faut lire la table au format `delta` pour
respecter son etat courant, et non lire tous les Parquet du repertoire.

Le pipeline regenere `reports/source_inventory.json`, `reports/batch_latest.json`
et les quatre bilans par jeu. Leurs modifications apres une execution locale sont
normales : ils contiennent notamment les heures d'ingestion et les chemins locaux.
Les rapports publies presentent les chemins d'inventaire relativement au depot.

## Validations complementaires archivees

- [environment_check.json](reports/environment_check.json) : workers Python,
  ecriture/relecture Delta, MERGE et time travel testes.
- [source_integrity_check.json](reports/source_integrity_check.json) : controle des
  empreintes des 26 CSV et de leur conformite aux sources.
- [replay_check.json](reports/replay_check.json) : contenu identique avant/apres
  relance pour les 12 tables, hors horodatage d'ingestion.

Ces fichiers sont des preuves archivees de l'execution locale validee. Le script
actuel ne regenere pas automatiquement ces trois essais complementaires ; il
execute les controles batch decrits dans les bilans par jeu. La table temporaire
du test d'environnement n'est pas conservee. Le test MERGE ne signifie pas que le
pipeline historique utilise MERGE : son mode d'ecriture est `overwrite`.

## Contrats et limites

- Bronze conserve les champs sources en texte et leur provenance ; Silver type
  les mesures, convertit les heures en UTC et enrichit les villes.
- Les heures J1 sont deja en UTC. Les heures J2 sont converties depuis
  `Africa/Casablanca`. L'heure source et son fuseau sont conserves.
- Les coordonnees de reference J1 et celles des requetes du lot sont distinctes.
- Une ligne invalide va en quarantaine, sans interpolation. Les copies exactes
  sont identifiees ; des mesures contradictoires sur une meme cle ville-heure
  provoquent un echec. Un rejet ou une couverture incomplete exige une revue.
- Les bornes de qualite sont techniques, sans signification sanitaire. Les unites
  des CSV historiques ne sont pas toutes embarquees ; leur verification complete
  reste une limite. Aucune conversion d'unite n'est realisee.
- Chaque jeu est reconstruit par remplacement de snapshot Delta. Une relance
  n'ajoute pas les lignes au contenu precedent, mais il n'existe pas de transaction
  globale entre les jeux et les couches. Consulter le bilan de chaque execution.
- L'execution validee est locale ; aucun deploiement sur cluster n'est revendique.
- Les alertes, les seuils metier, le streaming et l'orchestration appartiennent aux
  jalons suivants. Les calculs d'alertes du prototype ne sont pas portes ici.

Sous Windows, des messages de nettoyage de JAR verrouilles peuvent apparaitre a
l'arret de Spark. Examiner le code de sortie et les bilans JSON pour distinguer un
echec de traitement d'un nettoyage temporaire apres traitement reussi.
