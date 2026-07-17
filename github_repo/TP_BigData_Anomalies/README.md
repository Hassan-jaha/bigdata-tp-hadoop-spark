# TP — Détection automatique de fichiers CSV aberrants (Pipeline Big Data)

Master : Systèmes Intelligents pour l'Éducation — Module Big Data éducatif
Encadré par **HAJOUI Younes** — Réalisé par **Hassan Jaha** & **Youssef Zouiten**

## 🎯 Problématique

23 fichiers CSV issus de capteurs industriels doivent être analysés pour détecter
automatiquement ceux dont le comportement diffère des autres, via une chaîne
**HDFS → Hive → Spark MLlib → Spark Structured Streaming**.

## 📁 Contenu

```
TP_BigData_Anomalies/
├── docker/
│   └── Dockerfile                  # Image cluster : Hadoop 3.3.6 + Spark 3.5.1 + SSH auto
├── hive/
│   └── create_external_table.sql   # Table externe Hive + requêtes de vérification
├── spark/
│   ├── pipeline_batch.py           # Nettoyage + vecteurs + normalisation + KMeans (batch)
│   ├── generator.py                # Générateur de fichiers CSV perturbés (simulation streaming)
│   └── streaming_consumer.py       # Spark Structured Streaming (détection temps réel)
└── rapport/
    └── rapport_bigdata_anomalies_CSV.pdf
```

## 🏗️ Architecture

```
Machine Windows → Docker (bd-master + 2 workers) → HDFS (/data/capteurs)
                                                        │
                                        ┌───────────────┼────────────────┐
                                        ▼                                ▼
                              Hive (table externe)          Spark MLlib (batch)
                                                             nettoyage + vecteurs
                                                             normalisation + KMeans
                                                                        │
                                                                        ▼
                                                     Modèle sauvegardé (HDFS /models)
                                                                        │
                              Générateur (perturbations/60s) ──▶  Spark Structured
                                                                   Streaming (réutilise
                                                                   le modèle batch)
                                                                        │
                                                                        ▼
                                                        Tables Hive annotées
                                                 (resultats_clustering, resultats_streaming)
```

## 🚀 Reproduire le pipeline

```bash
# 1. Construire l'image et lancer le cluster
cd docker
docker build -t bigdata-cluster .
docker network create bigdata-net
docker run -itd --name bd-master  --hostname bd-master  --network bigdata-net -p 19870:9870 -p 18088:8088 -p 10001:10000 bigdata-cluster
docker run -itd --name bd-worker1 --hostname bd-worker1 --network bigdata-net bigdata-cluster
docker run -itd --name bd-worker2 --hostname bd-worker2 --network bigdata-net bigdata-cluster

# 2. Formater HDFS et démarrer Hadoop
docker exec -it bd-master bash
hdfs namenode -format -force -nonInteractive
start-dfs.sh && start-yarn.sh

# 3. Charger les 23 CSV dans HDFS
hdfs dfs -mkdir -p /data/capteurs
hdfs dfs -put *.csv /data/capteurs/

# 4. Créer la table Hive externe
hive -f hive/create_external_table.sql

# 5. Exécuter le pipeline batch (nettoyage + clustering)
spark-submit --master local[*] spark/pipeline_batch.py

# 6. Lancer le streaming (terminal A) puis le générateur (terminal B)
spark-submit --master local[*] spark/streaming_consumer.py
python3 spark/generator.py 5
```

## 📊 Résultat du clustering

| Groupe | Fichiers | Cluster | Anomalie |
|--------|----------|---------|----------|
| Lot normal (19 fichiers) | SOC1–SOC19 | 1 | Non |
| Lot aberrant (4 fichiers) | **SOC20, SOC21, SOC22, SOC23** | 0 | **Oui** |

Les fichiers SOC20-23 correspondent à une session de production nettement plus tardive
(octobre 2024 vs août/septembre 2024), retrouvée automatiquement par le KMeans sans aucune
information de date fournie à l'algorithme. Résultat validé et stable sur 4 vagues de
streaming avec perturbation aléatoire (±2%) : **100% de détections cohérentes**.

## ⚠️ Difficultés rencontrées (voir le rapport PDF pour le détail)

- Conflit de noms avec un cluster Docker préexistant
- Incohérence de hostname (`hadoop-master` vs `bd-master`) après renommage des conteneurs
- Version Hive introuvable sur `downloads.apache.org` (utiliser `archive.apache.org`)
- Conflit de base de métadonnées Derby (chemin non fixé dans `hive-site.xml`)

Voir le rapport complet dans `rapport/rapport_bigdata_anomalies_CSV.pdf` pour la démarche
pas à pas, les captures d'écran et l'architecture détaillée.
