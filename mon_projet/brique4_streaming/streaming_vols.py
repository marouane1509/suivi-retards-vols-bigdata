from pymongo import MongoClient
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder
    .appName("Suivi des retards de vols")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "3")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# Lire les nouveaux messages du topic Kafka vols_live.
messages = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "vols_live")
    .option("startingOffsets", "latest")
    .load()
)

# Décoder le JSON et convertir l'heure du vol en timestamp.
schema = """
    vol_id STRING,
    compagnie STRING,
    aeroport_depart STRING,
    retard_min INT,
    horodatage STRING
"""

vols = (
    messages.select(F.from_json(F.col("value").cast("string"), schema).alias("vol"))
    .select("vol.*")
    .withColumn("horodatage", F.to_timestamp("horodatage"))
    .dropna(subset=["aeroport_depart", "retard_min", "horodatage"])
)

# Compter les vols et calculer leur retard moyen par aéroport et par minute.
statistiques = (
    vols.withWatermark("horodatage", "2 minutes")
    .groupBy(F.window("horodatage", "1 minute"), "aeroport_depart")
    .agg(
        F.count("*").alias("nb_vols"),
        F.avg("retard_min").alias("retard_moy"),
    )
    .select(
        F.col("window.start").alias("debut"),
        F.col("window.end").alias("fin"),
        "aeroport_depart",
        "nb_vols",
        "retard_moy",
    )
)

def ecrire_dans_mongo(lot, numero_lot):
    with MongoClient("mongodb://mongo:27017") as client:
        collection = client["trafic_aerien"]["vols_live"]

        for ligne in lot.toLocalIterator():
            document = ligne.asDict()
            cle = {
                "debut": document["debut"],
                "fin": document["fin"],
                "aeroport_depart": document["aeroport_depart"],
            }
            collection.update_one(cle, {"$set": document}, upsert=True)


requete = (
    statistiques.writeStream
    .outputMode("update")
    .foreachBatch(ecrire_dans_mongo)
    .option("checkpointLocation", "/travail/checkpoint_vols_mongo")
    .start()
)

requete.awaitTermination()