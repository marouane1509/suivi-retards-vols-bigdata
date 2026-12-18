# Suivi des retards de vols : un pipeline Big Data de bout en bout

![Big Data International Airport](images/banniere_aeroport_finale.webp)

Projet de groupe réalisé en Master, dans le module Big Data Infrastructures, par **Ahmed**, **Kenza** et **Yahia**.

Le pipeline suit les départs de huit aéroports français (CDG, ORY, LYS, NCE, MRS, TLS, BOD, NTE). Il archive l'historique des vols, mesure les retards en direct et compare les deux dans une base de données. Les données sont fictives.

## Architecture

![Architecture du pipeline : HDFS, Spark batch, Kafka, Spark Structured Streaming, MongoDB](images/architecture_pipeline.jpg)

| Brique | Rôle | Outil | Réalisée par |
|---|---|---|---|
| [1. Stockage](mon_projet/brique1_stockage) | Déposer l'historique dans HDFS, le vérifier, en récupérer une copie locale | HDFS | Ahmed |
| [2. Batch](mon_projet/brique2_batch) | Calculer les retards par aéroport, par compagnie et les liaisons les plus fréquentes | Spark | Ahmed |
| [3. Ingestion](mon_projet/brique3_ingestion) | Recevoir le flux des départs dans un topic à 3 partitions | Kafka | Kenza |
| [4. Streaming](mon_projet/brique4_streaming) | Compter les vols et calculer le retard moyen par aéroport et par minute | Spark Structured Streaming | Kenza |
| [5. Résultats](mon_projet/brique5_mongodb) | Stocker et interroger les résultats | MongoDB | Yahia |
| [6. Bonus](mon_projet/brique6_ml_bonus) | Prédire si un vol sera retardé | Spark MLlib | Yahia |

Chaque dossier contient le code et une fiche qui l'explique. Yahia a aussi rédigé l'architecture détaillée et le volet cloud.

À la brique 2, Spark lit la copie locale du fichier récupérée depuis HDFS (`hdfs dfs -get`).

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

**Prérequis :** Git, PowerShell et Docker Desktop, avec au moins 6 Go de mémoire.

| Dossier | Contenu |
|---|---|
| `docker-compose.yml`, `hadoop/`, `labo/` | Les quatre conteneurs : `hadoop`, `kafka`, `mongo` et `labo` (Python, PySpark 3.5.3) |
| `scripts/` | Le producteur de messages et la vérification de l'environnement |
| `donnees/` | L'historique des vols |
| `mon_projet/` | Notre code, visible dans `labo` sous `/travail` |

L'environnement Docker, les scripts et les données viennent de l'enseignante du module et sont publiés avec son accord.

1. Récupérer le projet et démarrer les services. Le premier démarrage télécharge plusieurs Go.
   ```powershell
   git clone https://github.com/marouane1509/suivi-retards-vols-bigdata.git
   ```
   ```powershell
   cd suivi-retards-vols-bigdata
   ```
   ```powershell
   docker compose up -d --build
   ```
   ```powershell
   docker exec labo python /scripts/verifier_environnement.py
   ```
   La vérification doit se terminer par « Tout est pret. ».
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
   docker exec -it labo python /travail/brique4_streaming/streaming_vols.py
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
- Captures d'écran : [Ahmed](docs/preuves/ahmed/Legendes.md) (briques 1 et 2), [Kenza](docs/preuves/kenza/Legendes.md) (briques 3 à 5), [Yahia](docs/preuves/yahia/Legendes.md) (brique 5)

## Limites

- HDFS tourne avec un seul DataNode et une réplication de 1 : une panne de ce nœud ferait perdre les données.
- Spark s'exécute dans un seul conteneur, ce n'est pas un vrai cluster.
- MongoDB et Kafka n'ont pas d'authentification. Cette configuration convient à un usage local, pas à une mise en production.
