# Brique 3 — Ingestion Kafka

Réalisée par Kenza.

Le sujet B publie les départs simulés dans le topic `vols_live`.

## Créer le topic et vérifier ses trois partitions

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic vols_live --partitions 3 --replication-factor 1
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic vols_live
```

## Vérifier la réception des vols

Dans un premier PowerShell, lancer le consommateur :

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic vols_live --max-messages 5
```

Dans un deuxième PowerShell, depuis le même dossier, lancer le producteur :

```powershell
docker compose exec -T labo python /scripts/producteur.py --sujet B --debit 10 --duree 10
```

Lors du test, le topic avait trois partitions. Le producteur a envoyé 98 messages
et le consommateur a affiché cinq messages JSON, conformément à la limite demandée.

Captures : [légendes](../../docs/preuves/kenza/Legendes.md).
