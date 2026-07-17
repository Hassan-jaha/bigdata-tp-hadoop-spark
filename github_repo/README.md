# Big Data éducatif — Master SIE

Ce dépôt regroupe les travaux pratiques du module **Base de données avancée et Big Data
éducatif** (Master Systèmes Intelligents pour l'Éducation).

**Encadré par :** HAJOUI Younes
**Réalisé par :** Hassan Jaha & Youssef Zouiten
**Année universitaire :** 2025 – 2026

## 📚 Contenu du dépôt

| Dossier | Description |
|---------|-------------|
| [`TP2_TP3_Hadoop_Spark/`](./TP2_TP3_Hadoop_Spark) | Déploiement d'un cluster Hadoop (HDFS + MapReduce) avec Docker, puis traitement des mêmes données avec Apache Spark. Calcul du total des ventes par magasin. |
| [`TP_BigData_Anomalies/`](./TP_BigData_Anomalies) | Pipeline complet de détection automatique de fichiers CSV aberrants : HDFS, Hive, Spark MLlib (clustering KMeans) et Spark Structured Streaming. |

## 🧰 Stack technique commune

- **Docker / Docker Desktop** — conteneurisation du cluster (1 master + 2 workers)
- **Apache Hadoop 3.3.6** — HDFS + YARN + MapReduce
- **Apache Spark 3.5.1** — traitement batch (MLlib) et streaming (Structured Streaming)
- **Apache Hive 3.1.3** — tables externes et requêtes SQL sur HDFS
- **Environnement de développement** : Windows (PowerShell / cmd) + Docker Desktop

## 🗂️ Structure générale

```
.
├── README.md                        (ce fichier)
├── TP2_TP3_Hadoop_Spark/
│   ├── README.md
│   ├── docker/            (Dockerfile + fichiers de config Hadoop)
│   ├── mapreduce/          (WordCount.java, SalesByStore.java)
│   ├── spark/              (script PySpark)
│   └── rapport/            (rapport PDF)
└── TP_BigData_Anomalies/
    ├── README.md
    ├── docker/             (Dockerfile Hadoop + Spark)
    ├── hive/                (script SQL table externe)
    ├── spark/               (pipeline batch, générateur, streaming)
    └── rapport/             (rapport PDF)
```

Chaque sous-dossier contient son propre `README.md` avec les instructions détaillées de
reproduction, les résultats obtenus et les difficultés rencontrées.

## 📄 Licence

Projet académique réalisé dans le cadre du Master SIE — usage pédagogique.
