# Sujet B — Captures d'Ahmed

Brique 1 (stockage HDFS) : dépôt du fichier historique, vérification et copie locale. Brique 2 (Spark batch) : lecture de la copie locale, trois agrégations et enregistrement des résultats dans HDFS.

## 01-01 — Vérification de l'environnement et création du dossier HDFS

`01_HDFS/01-01_HDFS_verification_et_mkdir.png`

Le diagnostic de la prof confirme que Kafka, MongoDB, Spark et HDFS répondent et se termine par « Tout est pret ». La commande `hdfs dfs -mkdir -p /projet/vols` crée ensuite le dossier du projet dans HDFS.

## 01-02 — Dépôt du fichier dans HDFS

`01_HDFS/01-02_HDFS_put.png`

La commande `hdfs dfs -put` copie `vols_historique.csv` dans `/projet/vols`. Elle n'affiche rien quand le dépôt réussit.

## 01-03 — Vérification du dépôt

`01_HDFS/01-03_HDFS_ls_taille.png`

`hdfs dfs -ls /projet/vols` liste un fichier de 891001 octets, avec une réplication de 1.

## 01-04 — Contrôle du fichier : bloc et réplication

`01_HDFS/01-04_HDFS_fsck_bloc_replication.png`

`hdfs fsck` indique que le fichier de 891001 octets occupe 1 bloc, avec `replication=1` et une copie vivante sur le DataNode.

## 01-05 — État de santé du fichier

`01_HDFS/01-05_HDFS_fsck_healthy.png`

Le statut est HEALTHY : 1 DataNode, 1 fichier, 1 bloc validé de 891001 octets, répliqué à 100 %.

## 01-06 — Facteur de réplication

`01_HDFS/01-06_HDFS_fsck_facteur_replication.png`

Le facteur de réplication par défaut vaut 1. Aucun bloc n'est manquant, corrompu ou sous-répliqué.

## 01-07 — Blocs à codage d'effacement

`01_HDFS/01-07_HDFS_fsck_erasure_coding.png`

Aucun groupe de blocs à codage d'effacement : le fichier est stocké avec la réplication classique.

## 01-08 — Fin du contrôle

`01_HDFS/01-08_HDFS_fsck_fin_healthy.png`

Le contrôle se termine en confirmant que le chemin `/projet/vols/vols_historique.csv` est HEALTHY.

## 01-09 — Interface web de HDFS

`01_HDFS/01-09_HDFS_interface_web.png`

L'explorateur de fichiers de l'interface web (port 9870) affiche `vols_historique.csv` dans `/projet/vols` : 870.12 KB, réplication 1, taille de bloc 128 MB.

## 01-10 — Détail du bloc

`01_HDFS/01-10_HDFS_interface_web_bloc.png`

La fenêtre d'information du fichier montre le bloc 0 : identifiant 1073741825, taille 891001 octets, disponible sur le nœud `hadoop`.

## 01-11 — Copie locale récupérée depuis HDFS

`01_HDFS/01-11_HDFS_get_copie_locale.png`

Après `hdfs dfs -get`, le dossier `donnees` contient `vols_historique_copie_hdfs.csv`, de même taille que l'original (891001 octets). C'est cette copie que Spark lit à la brique 2.

## 02-01 — Lancement du programme Spark et lecture du fichier

`02_Spark_batch/02-01_Spark_lancement_nombre_vols.png`

Le programme `batch_vols.py` est lancé dans le conteneur `labo`. Spark lit la copie locale récupérée depuis HDFS et compte 15000 vols.

## 02-02 — Schéma des données

`02_Spark_batch/02-02_Spark_schema.png`

Spark détecte les types des colonnes : `horodatage` en timestamp, `retard_min` en entier, les autres colonnes en texte.

## 02-03 — Aperçu des données

`02_Spark_batch/02-03_Spark_apercu_5_lignes.png`

Les cinq premières lignes montrent les sept colonnes de l'historique. Le vol VL000004 a 18 minutes de retard et son statut vaut `retarde`.

## 02-04 et 02-05 — (a) Nombre de vols et retard moyen par aéroport de départ

`02_Spark_batch/02-04_Spark_a_retard_par_aeroport.png` et `02_Spark_batch/02-05_Spark_a_retard_par_aeroport_suite.png`

Le tableau donne, pour chacun des huit aéroports, le nombre de vols et le retard moyen en minutes. CDG a le plus de vols (3921) et le retard moyen le plus élevé (16.04 minutes).

## 02-06 — (b) Taux de vols retardés par compagnie

`02_Spark_batch/02-06_Spark_b_taux_retard_compagnie.png`

Pour chacune des six compagnies : nombre de vols, nombre de vols retardés et taux de retard en %. BlueWing a le taux le plus élevé (32.93 %), AeroNord le plus bas (16.33 %).

## 02-07 et 02-08 — (c) Les cinq liaisons les plus fréquentes et enregistrement

`02_Spark_batch/02-07_Spark_c_top5_liaisons.png` et `02_Spark_batch/02-08_Spark_c_top5_et_enregistrement.png`

CDG vers NCE est la liaison la plus fréquente (1244 vols). Le programme se termine en enregistrant les trois résultats dans `hdfs://hadoop:9000/projet/vols/resultats`.

## 02-09 — Résultats enregistrés dans HDFS

`02_Spark_batch/02-09_HDFS_resultats_parquet.png`

`hdfs dfs -ls /projet/vols/resultats` liste les trois dossiers Parquet : `retard_par_aeroport`, `taux_retard_compagnie` et `top5_liaisons`.
