# Brique 6 — Prédire les retards avec Spark MLlib (bonus)

Réalisée par Yahia.

[modele_retards.py](modele_retards.py) entraîne une régression logistique qui prédit si un vol sera retardé.

```powershell
docker exec labo python /travail/brique6_ml_bonus/modele_retards.py
```

- **Variables :** compagnie, aéroport de départ et heure du vol.
- **Pipeline :** `StringIndexer`, `OneHotEncoder`, `VectorAssembler`, puis `LogisticRegression`.
- **Découpage :** 80 % des vols pour l'apprentissage, 20 % pour le test.
- **Évaluation :** aire sous la courbe ROC, avec l'accuracy à côté.

## Pourquoi l'accuracy ne suffit pas

Environ un vol sur quatre est retardé. Un modèle qui répondrait toujours « à l'heure » aurait donc raison trois fois sur quatre sans jamais détecter un retard. L'aire sous la courbe ROC mesure si le modèle sait vraiment distinguer les deux cas.
