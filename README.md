# Suivi des retards de vols : un pipeline Big Data de bout en bout

![Big Data International Airport](images/banniere_aeroport_finale.webp)

Projet de groupe réalisé en Master, dans le module Big Data Infrastructures, par **Ahmed**, **Kenza** et **Yahia**.

Le pipeline suit les départs de huit aéroports français (CDG, ORY, LYS, NCE, MRS, TLS, BOD, NTE). Il archive l'historique des vols, mesure les retards en direct et compare les deux dans une base de données. Les données sont fictives.

## Architecture

![Schéma d'architecture du pipeline](docs/schema_architecture.png)

| Brique | Rôle | Outil | Code |
|---|---|---|---|
| 1. Stockage | Déposer l'historique dans HDFS, le vérifier, en récupérer une copie locale | HDFS | [commandes_hdfs.ps1](mon_projet/brique1_stockage/commandes_hdfs.ps1) |
| 2. Batch | Calculer les retards par aéroport, par compagnie et les liaisons les plus fréquentes | Spark | [batch_vols.py](mon_projet/brique2_batch/batch_vols.py) |
| 3. Ingestion | Recevoir le flux des départs dans un topic à 3 partitions | Kafka | [README](mon_projet/brique3_ingestion/README.md) |
| 4. Streaming | Compter les vols et calculer le retard moyen par aéroport et par minute | Spark Structured Streaming | [streaming_vols.py](mon_projet/brique4_streaming/streaming_vols.py) |
| 5. Résultats | Stocker et interroger les résultats | MongoDB | [ecrire_stats_vols.py](mon_projet/brique5_mongodb/ecrire_stats_vols.py), [requetes_mongo.py](mon_projet/brique5_mongodb/requetes_mongo.py) |
| 6. Bonus | Prédire si un vol sera retardé (régression logistique) | Spark MLlib | [modele_retards.py](mon_projet/brique6_ml_bonus/modele_retards.py) |

Spark lit la copie locale du fichier récupérée depuis HDFS (`hdfs dfs -get`), une étape qui n'apparaît pas sur le schéma.

## Quelques résultats

L'historique contient 15 000 vols.

| Aéroport de départ | Vols | Retard moyen (min) |
|---|---|---|
| CDG | 3921 | 16.04 |
| ORY | 2040 | 13.81 |
| MRS | 1518 | 13.20 |
| NCE | 2111 | 12.92 |
| LYS | 1628 | 12.25 |
| TLS | 1402 | 11.05 |
| BOD | 1191 | 10.95 |
| NTE | 1189 | 10.41 |

| Compagnie | Vols | Vols retardés (%) |
|---|---|---|
| BlueWing | 2408 | 32.93 |
| EuroJet | 2343 | 29.49 |
| MistralAir | 1853 | 25.80 |
| SkyFrance | 3557 | 23.08 |
| TransAlpes | 1863 | 21.52 |
| AeroNord | 2976 | 16.33 |

Un vol est compté comme retardé à partir de 15 minutes. La liaison la plus fréquente est CDG vers NCE, avec 1244 vols.

## Lancer le pipeline

**Prérequis :** Docker Desktop et PowerShell.

L'environnement Docker, le jeu de données et le producteur de messages ont été fournis dans le cadre du module. Ils ne sont pas redistribués ici. Pour exécuter le code, il faut quatre conteneurs nommés `hadoop`, `kafka`, `mongo` et `labo` (Python, PySpark 3.5.3, connecteur Kafka, pymongo). Dans `labo`, le dossier `mon_projet/` est monté sur `/travail`, et le dossier des données sur `/donnees`.

1. Démarrer les services :
   ```powershell
   docker compose up -d
   ```
2. Brique 1 : lancer une par une les commandes de `mon_projet/brique1_stockage/commandes_hdfs.ps1`.
3. Brique 2 :
   ```powershell
   docker exec labo python /travail/brique2_batch/batch_vols.py
   ```
4. Brique 3 : créer le topic.
   ```powershell
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic vols_live --partitions 3 --replication-factor 1
   ```
5. Brique 4 : lancer le streaming avant le producteur, dans une fenêtre séparée. Il tourne jusqu'à Ctrl+C.
   ```powershell
   docker exec labo python /travail/brique4_streaming/streaming_vols.py
   ```
6. Publier le flux pendant quelques minutes, dans une autre fenêtre :
   ```powershell
   docker exec labo python /scripts/producteur.py --sujet B --duree 180
   ```
7. Brique 5 :
   ```powershell
   docker exec labo python /travail/brique5_mongodb/ecrire_stats_vols.py
   ```
   ```powershell
   docker exec labo python /travail/brique5_mongodb/requetes_mongo.py
   ```
8. Brique 6 (bonus) :
   ```powershell
   docker exec labo python /travail/brique6_ml_bonus/modele_retards.py
   ```

## Noms utilisés

- Dossier HDFS : `/projet/vols`
- Topic Kafka : `vols_live`
- Base MongoDB : `trafic_aerien`, avec les collections `stats_vols` (historique) et `vols_live` (direct)

## Documentation

- [Architecture détaillée](docs/architecture.md)
- [Équivalents dans le cloud](docs/volet_cloud.md) : les coûts indiqués sont des ordres de grandeur, pas un relevé de tarifs
- Captures d'écran : [briques 1 et 2](docs/preuves/ahmed/Legendes.md), [briques 3 à 5](docs/preuves/kenza/Legendes.md), [exécution de la brique 5](docs/preuves/yahia/execution_mongo_live.png)

## Limites

- HDFS tourne avec un seul DataNode et une réplication de 1 : une panne de ce nœud ferait perdre les données.
- Spark s'exécute dans un seul conteneur, ce n'est pas un vrai cluster.
- MongoDB et Kafka n'ont pas d'authentification. Cette configuration convient à un usage local, pas à une mise en production.
