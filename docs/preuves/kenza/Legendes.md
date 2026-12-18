# Sujet B — Captures de Kenza

Vérifications de préparation, ingestion Kafka, calcul Spark en streaming et contrôle des fenêtres de CDG dans MongoDB.

## 00-01 — Vérification de Git

`00-01_Git_installe.png`

La commande `git --version` affiche la version installée sur ton PC.

## 00-02 — Création de la branche de travail

`00-02_Branche_kenza_vols_live.png`

Git crée la branche `kenza/vols-live` et confirme qu’elle est active.

## 00-03 — Démarrage des services Docker

`00-03_Demarrage_Docker.png`

Docker Compose démarre les quatre conteneurs du projet : Hadoop, Kafka, MongoDB et `labo`.

## 00-04 — Vérification de l’environnement

`00-04_Verification_des_services.png`

Le diagnostic confirme que le connecteur Kafka de Spark est présent, que MongoDB et HDFS répondent et que Spark démarre. L’avertissement Hadoop est suivi du message « Tout est prêt ».

## 03-01 — Création du topic Kafka

`03-01_Kafka_creation_topic_vols_live.png`

La commande crée `vols_live`. Kafka affiche un avertissement de nommage puis confirme la création du topic.

## 03-02 — Vérification des trois partitions Kafka

`03-02_Kafka_trois_partitions.png`

La description de `vols_live` affiche `PartitionCount: 3` et les partitions 0, 1 et 2.

## 03-03 — Publication des événements de vol

`03-03_Kafka_publication_vols.png`

Le producteur est configuré à 10 messages par seconde et termine son test après avoir envoyé 98 messages dans `vols_live`.

## 03-04 — Réception de cinq messages JSON

`03-04_Kafka_reception_JSON.png`

Le consommateur Kafka lit cinq événements. Chaque message affiche l’identifiant du vol, la compagnie, l’aéroport de départ, le retard en minutes et l’horodatage.

## 04-01 — Alimentation du flux pendant le test Spark

`04-01_Spark_alimentation_du_flux.png`

Le producteur est lancé avec une durée de 90 secondes. La capture le montre en cours d’exécution après 250 messages envoyés.

## 04-02 — Calcul des retards par aéroport sur une minute

`04-02_Spark_agregation_fenetre_une_minute.png`

Spark affiche les résultats de 20 h 59 à 21 h 00. Dans cette fenêtre, CDG compte 13 vols et un retard moyen de 20,23 minutes.

## 05-01 — Recherche des fenêtres de CDG dans MongoDB

`05-01_MongoDB_requete_fenetres_CDG.png`

Une requête `find` filtre `vols_live` sur CDG et trie par début de fenêtre décroissant. Le premier document visible couvre 21 h 12 à 21 h 13 (UTC), avec 102 vols et un retard moyen de 19,31 minutes.

## 05-02 — Comparaison de deux fenêtres pour CDG

`05-02_MongoDB_deux_fenetres_CDG.png`

MongoDB affiche deux fenêtres successives pour CDG, avec leurs heures de début et de fin, leur nombre de vols et leur retard moyen.
