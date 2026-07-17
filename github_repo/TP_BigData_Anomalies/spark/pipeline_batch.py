from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, regexp_replace, regexp_extract, input_file_name, when, lit
)
from pyspark.sql.types import DoubleType
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans

spark = (SparkSession.builder
         .appName("CapteursCleaningClustering")
         .enableHiveSupport()
         .getOrCreate())

# --------------------------------------------------------------
# 1) Colonnes (structure identique dans les 23 fichiers)
# --------------------------------------------------------------
colnames = [
    "date_mesure", "heure_mesure",
    "T1", "T2", "T3", "T4", "T5", "T6", "T7", "T8p1", "T8p2",
    "TAbluft", "TZuluft", "Volumenstrom", "Zuluft", "Abluft",
    "Foliendicke", "Fuellstand", "Geschwindigkeit", "Innendruck",
    "Rakelhoehe", "Ventilstellung"
]
sensor_cols = colnames[2:]

# --------------------------------------------------------------
# 2) Lecture brute depuis HDFS (les 23 fichiers d'un coup)
# --------------------------------------------------------------
raw = (spark.read
       .option("sep", ";")
       .option("header", "false")
       .csv("hdfs://bd-master:9000/data/capteurs/*.csv"))

raw = raw.toDF(*colnames)

# retirer les lignes d'en-tête répétées (une par fichier)
raw = raw.filter(col("T1") != "T1")

# ajouter le fichier source (nom SOCxx)
raw = raw.withColumn("source_file", input_file_name())
raw = raw.withColumn("fichier", regexp_extract(col("source_file"), r"(SOC\d+)\.csv", 1))

# --------------------------------------------------------------
# 3) Nettoyage : virgule décimale -> point, cast en DOUBLE
# --------------------------------------------------------------
for c in sensor_cols:
    raw = raw.withColumn(c, regexp_replace(col(c), ",", ".").cast(DoubleType()))

n_avant = raw.count()

# supprimer les enregistrements invalides (valeurs manquantes/non numériques)
clean = raw.dropna(subset=sensor_cols)

n_apres = clean.count()
print(f"\n=== Nettoyage ===")
print(f"Lignes avant nettoyage : {n_avant}")
print(f"Lignes après nettoyage : {n_apres}")
print(f"Lignes supprimées      : {n_avant - n_apres}")

clean.cache()

# --------------------------------------------------------------
# 4) Réduction : un vecteur (moyenne) par fichier
# --------------------------------------------------------------
vectors = clean.groupBy("fichier").avg(*sensor_cols)
for c in sensor_cols:
    vectors = vectors.withColumnRenamed(f"avg({c})", c)

print(f"\n=== Vecteurs caractéristiques (moyennes par fichier) ===")
vectors.orderBy("fichier").show(23, truncate=False)

vectors.write.mode("overwrite").saveAsTable("vecteurs_capteurs")

# --------------------------------------------------------------
# 5-6) Normalisation (Z-score / StandardScaler)
# --------------------------------------------------------------
assembler = VectorAssembler(inputCols=sensor_cols, outputCol="features_raw")
assembled = assembler.transform(vectors)

scaler = StandardScaler(inputCol="features_raw", outputCol="features",
                         withMean=True, withStd=True)
scaled = scaler.fit(assembled).transform(assembled)

# --------------------------------------------------------------
# 7-8) Clustering KMeans (k=2) + identification des anomalies
# --------------------------------------------------------------
kmeans = KMeans(k=2, seed=42, featuresCol="features", predictionCol="cluster")
model = kmeans.fit(scaled)
clustered = model.transform(scaled)

counts = {r["cluster"]: r["count"] for r in clustered.groupBy("cluster").count().collect()}
minority_cluster = min(counts, key=counts.get)
print(f"\n=== Clustering KMeans (k=2) ===")
print(f"Effectifs par cluster : {counts}")
print(f"Cluster minoritaire (considéré anomalie) : {minority_cluster}")

result = clustered.withColumn(
    "anomalie",
    when(col("cluster") == lit(minority_cluster), lit(True)).otherwise(lit(False))
)

print(f"\n=== Résultat final : fichiers normaux vs aberrants ===")
result.select("fichier", "cluster", "anomalie").orderBy("fichier").show(23)

result.select("fichier", "cluster", "anomalie") \
      .write.mode("overwrite").saveAsTable("resultats_clustering")

# --------------------------------------------------------------
# 9) Table Hive annotée = données brutes + annotation anomalie
# --------------------------------------------------------------
annotated = clean.join(
    result.select("fichier", "cluster", "anomalie"), on="fichier", how="left"
)
annotated.write.mode("overwrite").saveAsTable("capteurs_annotes")

print("\n=== Terminé : tables Hive créées ===")
print(" - vecteurs_capteurs")
print(" - resultats_clustering")
print(" - capteurs_annotes")

# --------------------------------------------------------------
# 10) Sauvegarde du scaler + modèle KMeans (réutilisés en streaming)
# --------------------------------------------------------------
scaler_model = scaler.fit(assembled)
scaler_model.write().overwrite().save("hdfs://bd-master:9000/models/scaler_model")
model.write().overwrite().save("hdfs://bd-master:9000/models/kmeans_model")
print("Modèles sauvegardés : hdfs:///models/scaler_model, hdfs:///models/kmeans_model")
print(f"Cluster minoritaire (référence anomalie) = {minority_cluster}")

spark.stop()
