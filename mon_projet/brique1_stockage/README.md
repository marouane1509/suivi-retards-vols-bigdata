# Brique 1 — Stockage HDFS

Réalisée par Ahmed.

Cette brique archive l'historique des vols dans HDFS, contrôle le dépôt, puis récupère une copie locale. C'est cette copie que Spark lit à la brique 2.

Les commandes sont dans [commandes_hdfs.ps1](commandes_hdfs.ps1). Elles se lancent une par une dans PowerShell.

| Étape | Commande HDFS |
|---|---|
| Créer le dossier `/projet/vols` | `hdfs dfs -mkdir -p` |
| Déposer `vols_historique.csv` | `hdfs dfs -put` |
| Vérifier la présence et la taille | `hdfs dfs -ls` |
| Contrôler les blocs et la réplication | `hdfs fsck` |
| Récupérer la copie locale | `hdfs dfs -get` |

## Résultat

Le fichier fait 891001 octets et tient dans 1 bloc, car la taille de bloc est de 128 Mo. La réplication vaut 1 et `fsck` renvoie l'état HEALTHY.

Captures : [légendes](../../docs/preuves/ahmed/Legendes.md).
