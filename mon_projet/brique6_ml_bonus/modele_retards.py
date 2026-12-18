"""
Brique 6 (Bonus ML - +2 pts) : Prediction des retards de vols avec PySpark MLlib.
- Cible : statut == "retarde" (1 = retarde, 0 = a_l_heure)
- Features : compagnie, aeroport_depart, heure (extraite de horodatage)
- Pipeline MLlib : StringIndexer -> OneHotEncoder -> VectorAssembler -> LogisticRegression
- Evaluation : Split 80/20, AUC ROC et comparaison avec l'Accuracy.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator

CHEMIN_CSV = "/donnees/vols_historique.csv"


def main():
    spark = (
        SparkSession.builder
        .appName("Brique6_ML_Bonus_Retards_Vols")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # 1. Chargement des donnees historiques (copie locale issue de HDFS)
    df = spark.read.option("header", True).option("inferSchema", True).csv(CHEMIN_CSV)

    # 2. Preparation des variables : extraction de l'heure et creation du label binaire
    df_ml = (
        df.withColumn("heure", F.hour(F.to_timestamp("horodatage")))
        .withColumn("label", F.when(F.col("statut") == "retarde", 1.0).otherwise(0.0))
        .select("compagnie", "aeroport_depart", "heure", "label")
        .dropna()
    )

    total = df_ml.count()
    nb_retardes = df_ml.filter(F.col("label") == 1.0).count()
    taux_retard = (nb_retardes / total) * 100
    print(f"Jeu de donnees : {total} vols dont {nb_retardes} retardes ({taux_retard:.2f} %)")

    # 3. Definition du Pipeline MLlib
    idx_compagnie = StringIndexer(inputCol="compagnie", outputCol="compagnie_idx", handleInvalid="keep")
    idx_aeroport = StringIndexer(inputCol="aeroport_depart", outputCol="aeroport_idx", handleInvalid="keep")

    enc_cat = OneHotEncoder(
        inputCols=["compagnie_idx", "aeroport_idx"],
        outputCols=["compagnie_ohe", "aeroport_ohe"]
    )

    assembler = VectorAssembler(
        inputCols=["compagnie_ohe", "aeroport_ohe", "heure"],
        outputCol="features"
    )

    lr = LogisticRegression(featuresCol="features", labelCol="label", maxIter=20)

    pipeline = Pipeline(stages=[idx_compagnie, idx_aeroport, enc_cat, assembler, lr])

    # 4. Split 80 % entrainement / 20 % test et entrainement
    train_df, test_df = df_ml.randomSplit([0.8, 0.2], seed=42)
    modele = pipeline.fit(train_df)
    predictions = modele.transform(test_df)

    # 5. Evaluation : AUC ROC et Accuracy
    eval_auc = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC")
    eval_acc = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName="accuracy")

    auc_roc = eval_auc.evaluate(predictions)
    accuracy = eval_acc.evaluate(predictions)

    print("\n=== RESULTATS DU MODELE (Regression Logistique - Split 80/20) ===")
    print(f"AUC ROC  : {auc_roc:.4f}")
    print(f"Accuracy : {accuracy * 100:.2f} %")
    print("\n=== ANALYSE : POURQUOI L'ACCURACY SEULE EST TROMPEUSE ===")
    print(
        f"Environ 1 vol sur 4 est retarde ({taux_retard:.1f} % de classe positive contre {100 - taux_retard:.1f} % a l'heure). "
        "Un modele naif qui predirait systematiquement 'a_l_heure' obtiendrait ~75 % d'accuracy "
        "sans detecter le moindre retard. L'AUC ROC mesure la capacite reelle du modele a discriminer "
        "un vol retarde d'un vol a l'heure independamment du seuil de decision."
    )

    spark.stop()


if __name__ == "__main__":
    main()
