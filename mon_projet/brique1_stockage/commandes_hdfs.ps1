# =====================================================================
# Brique 1 - Stockage HDFS (Sujet B : retards de vols)
# A lancer dans PowerShell, depuis le dossier qui contient docker-compose.yml,
# une fois les services demarres (docker compose up -d).
# Le dossier donnees/ de Windows s'appelle /donnees dans le conteneur hadoop.
# =====================================================================

# 1. Creer le dossier du projet dans HDFS (-p cree aussi /projet s'il n'existe pas)
docker exec hadoop hdfs dfs -mkdir -p /projet/vols

# 2. Deposer le fichier historique dans HDFS
#    (si le fichier est deja dans HDFS, la commande repond "File exists" : rien a refaire)
docker exec hadoop hdfs dfs -put /donnees/vols_historique.csv /projet/vols/

# 3. Verifier le depot : le fichier apparait avec sa taille en octets
docker exec hadoop hdfs dfs -ls /projet/vols

# 4. Controler le fichier : nombre de blocs, replication, etat (HEALTHY)
docker exec hadoop hdfs fsck /projet/vols/vols_historique.csv -files -blocks -locations

# 5. Recuperer une copie locale du fichier depuis HDFS.
#    C'est cette copie que Spark lit a la brique 2 (/donnees/vols_historique_copie_hdfs.csv dans le conteneur labo)
docker exec hadoop hdfs dfs -get /projet/vols/vols_historique.csv /donnees/vols_historique_copie_hdfs.csv

# 6. Verifier que la copie est bien arrivee dans le dossier donnees/ de Windows
Get-ChildItem donnees
