# Smart Parking V5 — Data Lakehouse

## 1. Présentation

Cette contribution concerne la partie Data Lakehouse du projet Smart Parking Big Data.

Elle complète l'architecture existante en documentant les couches Bronze, Silver et Gold, ainsi que le stockage objet MinIO et la gestion des tables Apache Hudi.

## 2. Architecture générale

Le Data Lakehouse utilise trois couches :

### Bronze — Raw Data

- Stockage des événements bruts provenant de Kafka.
- Conservation des données avant transformation.
- Possibilité de retraitement des événements.

Chemin V5 Streaming :

`s3a://bronze/realtime/parking_events/`

Checkpoint :

`s3a://bronze/checkpoints/parking_realtime_v5/`

### Silver — Cleaned Data

- Validation des événements.
- Vérification des identifiants et des zones.
- Déduplication des événements.
- Conservation du dernier état de chaque place.
- Mise à jour avec Apache Hudi Upsert.

Chemin :

`s3a://silver/realtime/parking_places/`

Table Hudi : `parking_places_realtime`

Record Key : `place_id`

### Gold — Business Data

- Agrégation des données par zone.
- Calcul des places occupées et libres.
- Calcul du taux d'occupation.
- Préparation des statistiques pour la visualisation.

Chemin :

`s3a://gold/realtime/parking_statistics/`

Table Hudi : `parking_statistics_realtime`

Record Key : `zone`

## 3. Technologies utilisées

| Technologie | Rôle |
|---|---|
| Apache Spark 3.5.3 | Traitement distribué |
| Apache Hudi 0.15.0 | Gestion des tables et Upsert |
| MinIO | Stockage objet compatible S3 |
| Hadoop AWS 3.3.4 | Accès S3A |
| Apache Kafka 3.9.1 | Transport des événements |
| Docker Compose | Environnement d'exécution |

## 4. Qualité des données

Les règles de validation comprennent :

- Présence des champs obligatoires.
- Validation de l'identifiant de l'événement.
- Validation de l'identifiant de la place.
- Vérification des zones A, B, C et D.
- Vérification de la valeur d'occupation (0 ou 1).
- Vérification de la présence du timestamp.
- Détection des événements dupliqués.

Le fichier `spark/lakehouse_quality.py` regroupe des fonctions de contrôle de qualité pour les événements et les états des places.

## 5. Gestion et inspection des tables

Le fichier `spark/lakehouse_maintenance.py` fournit une inspection en lecture seule des chemins Hudi V5.

Il permet de :

- Vérifier l'existence des chemins.
- Vérifier la présence des métadonnées `.hoodie`.
- Lire les tables Hudi disponibles.
- Afficher le nombre d'enregistrements et les colonnes.
- Signaler les erreurs de lecture.

Cette version ne réalise aucune suppression, aucun nettoyage automatique et aucune compaction.

**Important :** les événements Bronze sont stockés au format brut et ne constituent pas nécessairement une table Hudi. Leur absence de métadonnées `.hoodie` est donc normale.

## 6. Compatibilité et protection des données

Les chemins V5 Streaming sont séparés des chemins historiques V4.

Les traitements V4 restent disponibles.

Les scripts d'inspection ne modifient pas les données existantes et ne suppriment aucun bucket, checkpoint ou volume Docker.

Les écritures concurrentes sur une même table Hudi ou un même checkpoint doivent être évitées.

## 7. Limites et perspectives

- Ajouter des contrôles automatisés sur les tables Hudi.
- Étendre les contrôles de qualité aux 100 places.
- Améliorer les performances des écritures Hudi.
- Étudier les stratégies de compaction et de nettoyage adaptées.
- Renforcer la supervision des données Bronze, Silver et Gold.
