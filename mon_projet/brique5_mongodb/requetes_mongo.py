import argparse
from pymongo import MongoClient

parser = argparse.ArgumentParser()
parser.add_argument("--uri", default="mongodb://mongo:27017")
parser.add_argument("--base", default="trafic_aerien")
args = parser.parse_args()

client = MongoClient(args.uri)
db = client[args.base]
vols_live = db["vols_live"]
stats_vols = db["stats_vols"]

print("=== 1. VOLS LIVE AU DEPART DE CDG (find) ===")
vols_cdg = list(vols_live.find({"aeroport_depart": "CDG"}, {"_id": 0}))
print(f"Nombre de fenetres trouvees pour CDG : {len(vols_cdg)}")
for doc in vols_cdg[:5]:
    print(doc)

print("\n=== 2. RETARD MOYEN PAR AEROPORT EN DIRECT ($group + $sort) ===")
pipeline = [
    {
        "$group": {
            "_id": "$aeroport_depart",
            "retard_moy_live": {"$avg": "$retard_moy"},
            "total_vols_live": {"$sum": "$nb_vols"},
        }
    },
    {"$sort": {"retard_moy_live": -1}},
]
resultats_live = list(vols_live.aggregate(pipeline))
for r in resultats_live:
    print(
        f"Aeroport: {r['_id']} | Retard moyen live: {r['retard_moy_live']:.2f} min "
        f"| Vols observes: {r['total_vols_live']}"
    )

print("\n=== 3. COMPARAISON TEMPS REEL (vols_live) VS HISTORIQUE (stats_vols) ===")
historique = {
    doc["aeroport_depart"]: doc["retard_moyen"]
    for doc in stats_vols.find({"indicateur": "retard_par_aeroport"}, {"_id": 0})
    if "aeroport_depart" in doc and "retard_moyen" in doc
}

if not historique:
    print("Aucune donnee historique trouvee dans stats_vols (indicateur='retard_par_aeroport').")
else:
    for r in resultats_live:
        aero = r["_id"]
        moy_live = r["retard_moy_live"]
        if aero in historique:
            moy_hist = historique[aero]
            ecart = moy_live - moy_hist
            print(
                f"Aeroport: {aero} | Historique: {moy_hist:.2f} min | "
                f"Live: {moy_live:.2f} min | Ecart: {ecart:+.2f} min"
            )
        else:
            print(f"Aeroport: {aero} | Live: {moy_live:.2f} min | Pas de reference historique")

client.close()
