import argparse
from pyspark.sql import SparkSession
from pymongo import MongoClient

parser = argparse.ArgumentParser()
parser.add_argument("--dossier_entree", default="hdfs://hadoop:9000/projet/vols/resultats")
parser.add_argument("--uri", default="mongodb://mongo:27017")
parser.add_argument("--base", default="trafic_aerien")
args = parser.parse_args()

spark = SparkSession.builder.appName("ecrire_stats_vols").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

indicateurs = [
    "retard_par_aeroport",
    "taux_retard_compagnie",
    "top5_liaisons",
]

documents = []
for nom in indicateurs:
    chemin = f"{args.dossier_entree}/{nom}"
    df = spark.read.parquet(chemin)
    for ligne in df.collect():
        doc = ligne.asDict()
        doc["indicateur"] = nom
        documents.append(doc)

spark.stop()

collection = MongoClient(args.uri)[args.base]["stats_vols"]
collection.drop()
if documents:
    collection.insert_many(documents)

print(collection.count_documents({}), "documents ecrits dans", args.base + ".stats_vols")
