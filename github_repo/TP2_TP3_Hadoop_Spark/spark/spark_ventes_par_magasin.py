# TP3 - Traitement distribue avec Apache Spark
# Calcule le total des ventes par magasin a partir de purchases.txt (HDFS)
#
# Lancement : pyspark   (puis coller ce script ligne par ligne)
# ou         : spark-submit spark_ventes_par_magasin.py

from pyspark.sql import SparkSession
from pyspark.sql.functions import sum as spark_sum

spark = SparkSession.builder.appName("VentesParMagasin").getOrCreate()

df = spark.read.csv("input/purchases.txt", sep="\t", inferSchema=True)
df = df.toDF("date", "temps", "magasin", "produit", "cout", "paiement")

# Total des ventes par magasin
df.groupBy("magasin") \
  .agg(spark_sum("cout").alias("total_ventes")) \
  .show()

# Top magasins (tries par total decroissant)
df.groupBy("magasin") \
  .agg(spark_sum("cout").alias("total")) \
  .orderBy("total", ascending=False) \
  .show()

# Produits les plus vendus
df.groupBy("produit").count().show()

# Chiffre d'affaires total
df.select(spark_sum("cout")).show()

# Sauvegarde des resultats
df.groupBy("magasin") \
  .agg(spark_sum("cout").alias("total_ventes")) \
  .write.mode("overwrite").csv("output_spark")

spark.stop()
