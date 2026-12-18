# Brique 2 - Traitement batch avec Spark (Sujet B : retards de vols)
# Lancement (PowerShell, dossier du projet) :
#   docker exec labo python /travail/brique2_batch/batch_vols.py
#
# Lit la copie locale recuperee depuis HDFS a la brique 1, calcule les 3 resultats
# demandes par l'enonce, les affiche, puis les enregistre en Parquet dans HDFS.

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Fichier d'entree : la copie locale (dossier donnees/ de Windows = /donnees dans le conteneur labo)
ENTREE = "file:///donnees/vols_historique_copie_hdfs.csv"
# Dossier de sortie dans HDFS pour les 3 resultats
SORTIE = "hdfs://hadoop:9000/projet/vols/resultats"

# Demarrer Spark. La replication HDFS vaut 1 car il n'y a qu'un DataNode.
spark = (
    SparkSession.builder.appName("batch_vols")
    .config("spark.hadoop.dfs.replication", "1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# Lecture du CSV : la premiere ligne contient les noms de colonnes,
# Spark devine le type de chaque colonne (texte, entier...)
vols = spark.read.csv(ENTREE, header=True, inferSchema=True)

print("Nombre de vols lus :", vols.count())
vols.printSchema()
vols.show(5, truncate=False)

# (a) Nombre de vols et retard moyen par aeroport de depart
retard_par_aeroport = (
    vols.groupBy("aeroport_depart")
    .agg(
        F.count("*").alias("nb_vols"),
        F.round(F.avg("retard_min"), 2).alias("retard_moyen"),
    )
    .orderBy("aeroport_depart")
)
print("(a) Nombre de vols et retard moyen (minutes) par aeroport de depart")
retard_par_aeroport.show(truncate=False)

# (b) Taux de vols retardes (en %) par compagnie
#     statut vaut "retarde" quand retard_min >= 15 (regle de l'enonce)
taux_retard_compagnie = (
    vols.groupBy("compagnie")
    .agg(
        F.count("*").alias("nb_vols"),
        F.sum(F.when(F.col("statut") == "retarde", 1).otherwise(0)).alias("nb_retardes"),
    )
    .withColumn("taux_retard_pct", F.round(F.col("nb_retardes") * 100 / F.col("nb_vols"), 2))
    .orderBy(F.desc("taux_retard_pct"))
)
print("(b) Taux de vols retardes (%) par compagnie")
taux_retard_compagnie.show(truncate=False)

# (c) Les 5 liaisons (depart -> arrivee) les plus frequentes
#     en cas d'egalite, on trie par nom pour avoir toujours le meme resultat
top5_liaisons = (
    vols.groupBy("aeroport_depart", "aeroport_arrivee")
    .agg(F.count("*").alias("nb_vols"))
    .orderBy(F.desc("nb_vols"), "aeroport_depart", "aeroport_arrivee")
    .limit(5)
)
print("(c) Les 5 liaisons les plus frequentes")
top5_liaisons.show(truncate=False)

# Enregistrement des 3 resultats en Parquet dans HDFS (ecrase la version precedente)
retard_par_aeroport.write.mode("overwrite").parquet(SORTIE + "/retard_par_aeroport")
taux_retard_compagnie.write.mode("overwrite").parquet(SORTIE + "/taux_retard_compagnie")
top5_liaisons.write.mode("overwrite").parquet(SORTIE + "/top5_liaisons")
print("Resultats enregistres dans", SORTIE)

spark.stop()
