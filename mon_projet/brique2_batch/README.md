# Brique 2 — Traitement batch avec Spark

Réalisée par Ahmed.

[batch_vols.py](batch_vols.py) lit la copie locale de l'historique, calcule trois résultats, les affiche et les enregistre en Parquet dans HDFS.

```powershell
docker exec labo python /travail/brique2_batch/batch_vols.py
```

| Résultat | Dossier dans `/projet/vols/resultats` |
|---|---|
| Nombre de vols et retard moyen par aéroport de départ | `retard_par_aeroport` |
| Taux de vols retardés par compagnie | `taux_retard_compagnie` |
| Cinq liaisons les plus fréquentes | `top5_liaisons` |

## Les cinq liaisons les plus fréquentes

| Départ | Arrivée | Vols |
|---|---|---|
| CDG | NCE | 1244 |
| CDG | MRS | 840 |
| NCE | CDG | 769 |
| CDG | LYS | 736 |
| ORY | NCE | 727 |

Les deux autres tableaux sont dans le [README principal](../../README.md#quelques-résultats).

Captures : [légendes](../../docs/preuves/ahmed/Legendes.md).
