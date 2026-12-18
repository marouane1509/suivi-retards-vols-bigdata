# Brique 4 — Streaming avec Spark Structured Streaming

Réalisée par Kenza.

[streaming_vols.py](streaming_vols.py) lit le topic Kafka `vols_live` en continu et écrit les résultats dans MongoDB.

1. Décoder chaque message JSON avec un schéma explicite (`from_json`).
2. Convertir l'horodatage en date (`to_timestamp`).
3. Grouper les vols par aéroport de départ et par fenêtre fixe d'une minute, en acceptant jusqu'à deux minutes de retard (`withWatermark`).
4. Calculer le nombre de vols (`nb_vols`) et le retard moyen (`retard_moy`).
5. Écrire chaque lot dans `trafic_aerien.vols_live` avec `foreachBatch`. L'upsert évite les doublons quand une fenêtre est mise à jour.

## Lancement

Le programme se lance avant le producteur, car il ne lit que les nouveaux messages. Ctrl+C l'arrête.

```powershell
docker exec -it labo python /travail/brique4_streaming/streaming_vols.py
```

Spark garde sa progression dans `mon_projet/checkpoint_vols_mongo`. Il faut supprimer ce dossier si le topic est recréé.

Captures : [légendes](../../docs/preuves/kenza/Legendes.md).
