# Brique 5 — Résultats dans MongoDB

Réalisée par Yahia.

| Programme | Rôle |
|---|---|
| [ecrire_stats_vols.py](ecrire_stats_vols.py) | Copie les trois résultats Parquet de la brique 2 dans la collection `stats_vols` |
| [requetes_mongo.py](requetes_mongo.py) | Interroge `vols_live` et compare le direct à l'historique |

```powershell
docker exec labo python /travail/brique5_mongodb/ecrire_stats_vols.py
```
```powershell
docker exec labo python /travail/brique5_mongodb/requetes_mongo.py
```

## Requêtes

- les fenêtres de l'aéroport CDG (`find`) ;
- le retard moyen par aéroport (`$group` puis `$sort`) ;
- l'écart entre le direct et l'historique.

## Exemple de résultat

Exécution du 30 novembre 2026, sur deux fenêtres pour CDG :

| Aéroport | Historique (min) | Direct (min) | Écart (min) |
|---|---|---|---|
| LYS | 12.25 | 14.64 | +2.39 |
| NCE | 12.92 | 12.50 | -0.42 |
| MRS | 13.20 | 11.73 | -1.47 |
| CDG | 16.04 | 10.83 | -5.21 |
| NTE | 10.41 | 9.44 | -0.97 |
| ORY | 13.81 | 7.66 | -6.15 |
| TLS | 11.05 | 6.18 | -4.87 |
| BOD | 10.95 | 4.62 | -6.32 |

Ces écarts sont à lire avec prudence : le flux n'a tourné que peu de temps. Le retard moyen en direct est aussi la moyenne des fenêtres, sans tenir compte du nombre de vols dans chacune.

Captures : [légendes](../../docs/preuves/yahia/Legendes.md).
