# TP2 & TP3 : Architecture et Écosystème Big Data (Hadoop, MapReduce & Docker)

Ce dépôt contient les travaux pratiques (TP2 et TP3) portant sur la configuration d'un cluster Hadoop sous Docker et l'implémentation d'applications distribuées avec MapReduce.

## 🚀 Contenu du Projet

Le projet est structuré comme suit :

### 1. Environnement Docker (`/docker`)
Configuration complète pour déployer un cluster Hadoop conteneurisé :
*   **`Dockerfile`** : Image personnalisée incluant Java, Hadoop, SSH et les configurations nécessaires.
*   **`config/`** : Fichiers de configuration du cluster Hadoop/YARN :
    *   `core-site.xml` & `hdfs-site.xml` : Configuration du système de fichiers distribué (HDFS).
    *   `yarn-site.xml` & `mapred-site.xml` : Configuration du gestionnaire de ressources YARN et de MapReduce.
    *   `workers` : Définition des nœuds esclaves du cluster.
    *   `ssh_config` & `hadoop-env.sh` : Paramètres d'environnement et connectivité SSH inter-nœuds.

### 2. Applications MapReduce (`/mapreduce`)
Développement de programmes de traitement de données distribués en Java :
*   **`WordCount.java`** : Exemple classique de comptage de mots pour valider le bon fonctionnement du cluster.
*   **`SalesByStore.java`** : Application d'analyse de données financières permettant de calculer le total des ventes par magasin.

### 3. Rapport d'Évaluation (`/rapport`)
*   **`rapport_TP2_TP3_BigData.pdf`** : Documentation textuelle détaillée résumant les étapes d'installation, de configuration, d'exécution des jobs MapReduce ainsi que l'analyse des résultats.

## 🛠️ Prérequis

*   Docker & Docker Compose
*   Java JDK 8 ou supérieur
*   Apache Maven (pour la compilation des fichiers Java)

## 📖 Étapes de Mise en Œuvre (Résumé)

1.  **Construction et Lancement du Cluster** : Cloner le dépôt et lancer les conteneurs via Docker pour initialiser le NameNode et les DataNodes.
2.  **Formatage du HDFS** : Initialiser le système de fichiers distribué.
3.  **Compilation des Jobs** : Compiler `WordCount.java` et `SalesByStore.java` en fichiers `.jar`.
4.  **Exécution** : Charger les fichiers de données d'entrée (fichiers textes, datasets de ventes) sur HDFS et soumettre les Jobs à YARN.
5.  **Récupération des Résultats** : Consulter les fichiers de sortie générés dans le HDFS.
