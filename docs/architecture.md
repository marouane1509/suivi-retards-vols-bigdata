# Architecture Technique du Pipeline Big Data — Sujet B (Trafic Aérien)

## 1. Vue d'ensemble (Architecture Lambda)

Le pipeline repose sur une **architecture Lambda** conteneurisée sous Docker Compose (`hadoop`, `kafka`, `mongo`, `labo`) qui combine deux voies de traitement complémentaires convergeant vers une base de données NoSQL unique (`trafic_aerien` sous MongoDB) :

1. **Voie Batch (Traitement historique — Briques 1, 2 et 5a) :** Ingestion de données volumineuses au repos (`vols_historique.csv`, 15 000 vols) dans HDFS, calcul distribué d'indicateurs de référence via Apache Spark Batch (format Parquet), puis chargement dans `trafic_aerien.stats_vols`.
2. **Voie Temps Réel / Speed Layer (Traitement continu — Briques 3, 4 et 5b) :** Ingestion en continu d'événements de départ via Apache Kafka (topic `vols_live`, 3 partitions), agrégation par fenêtres glissantes/tumbling d'1 minute avec gestion des retards (watermark de 2 minutes) via Spark Structured Streaming, et mise à jour incrémentale (`upsert`) dans `trafic_aerien.vols_live`.
3. **Couche de Service / Serving Layer (Restitution — Brique 5c) :** Interrogation unifiée de MongoDB (`requetes_mongo.py`) pour consulter l'état d'un aéroport cible (`CDG`), classer les aéroports selon leur retard moyen en direct et mesurer l'écart entre la situation temps réel et la référence historique.

---

## 2. Schéma d'architecture

![Schéma d'architecture du pipeline Big Data](schema_architecture.png)

---

## 3. Détail des flux et contrats de données

| Brique | Composant | Entrée | Traitement | Sortie / Contrat de données |
| :--- | :--- | :--- | :--- | :--- |
| **1. Stockage** | HDFS (`hadoop`) | `/donnees/vols_historique.csv` | Réplication de blocs HDFS | `/projet/vols/vols_historique.csv` |
| **2. Batch** | PySpark (`batch_vols.py`) | Copie HDFS locale (15 000 lignes) | Agrégations par aéroport, compagnie et liaison | 3 tables Parquet dans `/projet/vols/resultats/` |
| **3. Ingestion** | Apache Kafka (`kafka`) | `producteur.py` (flux JSON) | Partitionnement sur 3 partitions | Topic `vols_live` (`vol_id`, `compagnie`, `aeroport_depart`, `retard_min`, `horodatage`) |
| **4. Streaming** | Spark Streaming (`streaming_vols.py`) | Topic Kafka `vols_live` | Fenêtre `1 min`, watermark `2 min`, `foreachBatch` | Collection MongoDB `trafic_aerien.vols_live` (`debut`, `fin`, `aeroport_depart`, `nb_vols`, `retard_moy`) |
| **5. NoSQL / Serving** | MongoDB (`ecrire_stats_vols.py` & `requetes_mongo.py`) | 3 Parquet HDFS + `vols_live` | Chargement `stats_vols` + croisement analytique | `trafic_aerien.stats_vols` (19 docs) + indicateurs d'écart live vs historique |
