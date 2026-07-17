# TP2 & TP3 — Hadoop (HDFS & MapReduce) et Apache Spark

Master : Systèmes Intelligents pour l'Éducation — Module Big Data éducatif
Encadré par **HAJOUI Younes** — Réalisé par **Hassan Jaha** & **Youssef Zouiten**

## 📁 Contenu

```
TP2_TP3_Hadoop_Spark/
├── docker/
│   ├── Dockerfile              # Image du cluster Hadoop (Ubuntu 20.04 + Hadoop 3.3.6)
│   └── config/                 # Fichiers de configuration Hadoop
│       ├── hadoop-env.sh
│       ├── core-site.xml
│       ├── hdfs-site.xml
│       ├── mapred-site.xml
│       ├── yarn-site.xml
│       ├── ssh_config
│       └── workers
├── mapreduce/
│   ├── WordCount.java           # Exemple générique MapReduce
│   └── SalesByStore.java        # Exercice : total des ventes par magasin
├── spark/
│   └── spark_ventes_par_magasin.py   # Même calcul avec PySpark (TP3)
└── rapport/
    └── rapport_TP2_TP3_BigData.pdf
```

## 🚀 Reproduire le cluster

```bash
# 1. Construire l'image
cd docker
docker build -t hadoop-cluster .

# 2. Créer le réseau et lancer les conteneurs
docker network create hadoop
docker run -itd --name hadoop-master --hostname hadoop-master --network hadoop -p 9870:9870 -p 8088:8088 hadoop-cluster
docker run -itd --name hadoop-worker1 --hostname hadoop-worker1 --network hadoop hadoop-cluster
docker run -itd --name hadoop-worker2 --hostname hadoop-worker2 --network hadoop hadoop-cluster

# 3. Initialiser HDFS (une seule fois)
docker exec -it hadoop-master bash
hdfs namenode -format -force -nonInteractive
start-dfs.sh && start-yarn.sh
```

## 📊 Résultats obtenus

| Magasin | Total des ventes |
|---------|-------------------|
| MagasinA | 44.40 |
| MagasinB | 34.65 |
| MagasinC | 36.95 |

Résultat validé par deux méthodes indépendantes (MapReduce Java et PySpark), avec un
chiffre d'affaires total identique de **116.0**.

## ⚠️ Difficultés rencontrées (voir le rapport PDF pour le détail)

- Fins de ligne Windows (CRLF) dans les fichiers de configuration édités sous Notepad
- Démarrage de HDFS en tant que `root` (variables `HDFS_*_USER` requises)
- Authentification SSH entre le master et les workers
- Erreur `MRAppMaster` liée à `HADOOP_MAPRED_HOME` non propagée à YARN

Voir le rapport complet dans `rapport/rapport_TP2_TP3_BigData.pdf` pour la démarche pas à
pas, les captures d'écran et l'ensemble des commandes utilisées.
