# Volet Cloud — Transposition et Comparatif Économique (Sujet B)

## 1. Objectif de la migration Cloud

L'infrastructure locale exécutée sous Docker Compose (`hadoop`, `kafka`, `mongo`, `labo`) valide le fonctionnement fonctionnel du pipeline. En production, pour absorber le trafic réel de plusieurs centaines d'aéroports internationaux sans gérer l'administration système des clusters (mises à jour, réplication matérielle, haute disponibilité), chaque brique est transposée vers des **services managés (PaaS / Serverless)**.

---

## 2. Équivalence des 5 briques chez les principaux fournisseurs Cloud

| Brique locale (Docker) | Rôle dans le pipeline | AWS (Amazon Web Services) | Google Cloud Platform (GCP) | Microsoft Azure |
| :--- | :--- | :--- | :--- | :--- |
| **1. HDFS** (`/projet/vols`) | Stockage distribué des fichiers CSV bruts et résultats Parquet | **Amazon S3** (Stockage objet Standard) | **Google Cloud Storage (GCS)** | **Azure Data Lake Storage Gen2** |
| **2. Spark Batch** (`batch_vols.py`) | Calculs historiques périodiques (retard moyen, taux, top 5) | **AWS Glue** (Serverless Spark) ou **Amazon EMR** | **Cloud Dataproc** (Cluster éphémère ou Serverless) | **Azure Synapse Analytics** / **Databricks** |
| **3. Apache Kafka** (`vols_live`) | Bus de messages temps réel partitionné | **Amazon MSK** (Managed Streaming for Kafka) | **Confluent Cloud on GCP** ou **Cloud Pub/Sub** | **Azure Event Hubs** (compatible protocole Kafka) |
| **4. Spark Streaming** (`streaming_vols.py`) | Fenêtrage temps réel (1 min) et agrégation continue | **Amazon EMR on EKS** / **Kinesis Data Analytics** | **Cloud Dataflow** ou **Dataproc Streaming** | **Azure Databricks** / **Stream Analytics** |
| **5. MongoDB** (`trafic_aerien`) | Base documentaire servant les collections `stats_vols` et `vols_live` | **MongoDB Atlas (sur AWS)** ou **Amazon DocumentDB** | **MongoDB Atlas (sur GCP)** | **Azure Cosmos DB for MongoDB** |

---

## 3. Hypothèses de dimensionnement et comparatif de coûts mensuels

Pour comparer objectivement les offres, on retient un **scénario de production intermédiaire** représentatif d'un réseau régional européen :
* **Stockage historique (S3 / GCS / ADLS) :** `500 Go` de fichiers CSV et archives Parquet (région Europe — Paris / Belgique / France Centre).
* **Traitement Batch :** `1 exécution quotidienne` de 30 minutes sur 4 vCPU / 16 Go RAM (~15 heures de calcul par mois).
* **Flux Temps Réel (Kafka + Streaming) :** Débit moyen continu de `500 messages/seconde` (~1,3 milliard d'événements/mois) avec 3 partitions et 1 worker streaming permanent (2 vCPU / 8 Go RAM).
* **Base NoSQL (MongoDB) :** Instance dédiée managée (équivalent cluster M10 / `2 vCPU`, `4 Go RAM`, `40 Go SSD`, sauvegardes automatiques).

| Poste de coût | AWS (eu-west-3 Paris) | GCP (europe-west1) | Azure (France Central) |
| :--- | :---: | :---: | :---: |
| **Stockage objet (500 Go + requêtes)** | ~12 € / mois (S3 Standard) | ~10 € / mois (GCS Standard) | ~10 € / mois (ADLS Gen2 Hot) |
| **Spark Batch (15 h/mois serverless)** | ~14 € / mois (AWS Glue 2 DPU) | ~11 € / mois (Dataproc Serverless) | ~15 € / mois (Synapse Spark Pool) |
| **Broker Kafka managé (24/7)** | ~145 € / mois (MSK `kafka.t3.small` x2) | ~110 € / mois (Pub/Sub ou Confluent Basic) | ~95 € / mois (Event Hubs Standard) |
| **Spark Streaming continu (24/7)** | ~85 € / mois (EMR / Glue Streaming) | ~75 € / mois (Dataproc Worker 24/7) | ~80 € / mois (Databricks Jobs Compute) |
| **Base MongoDB managée (40 Go SSD)** | ~60 € / mois (MongoDB Atlas M10) | ~60 € / mois (MongoDB Atlas M10) | ~65 € / mois (Cosmos DB MongoDB RU) |
| **TOTAL ESTIMÉ MENSUEL** | **~316 € / mois** | **~266 € / mois** | **~265 € / mois** |

*(Remarque : les montants ci-dessus sont des ordres de grandeur indicatifs hors trafic réseau sortant inter-régions ; l'usage d'instances Spot/Preemptible pour le Batch ou d'un dimensionnement auto-scalable permet de réduire la facture de 20 à 30 %.)*

---

## 4. Synthèse et recommandation architecturale

* **Séparation stockage / calcul :** Contrairement au cluster HDFS local où stockage et calcul sont couplés, le passage à **S3 / GCS / ADLS** permet d'éteindre les nœuds Spark Batch entre deux exécutions quotidiennes tout en conservant les Parquet à moindre coût (~10-12 €/mois).
* **Choix le plus équilibré pour ce projet :** **GCP (Cloud Storage + Dataproc Serverless + Pub/Sub + MongoDB Atlas)** ou **Azure (ADLS Gen2 + Event Hubs compatible Kafka + Cosmos DB)** offrent le meilleur compromis coût/simplicité (~265 €/mois), car Event Hubs et Pub/Sub évitent le coût fixe de maintien de brokers Kafka dédiés 24h/24 tout en conservant le code PySpark existant quasi inchangé.
