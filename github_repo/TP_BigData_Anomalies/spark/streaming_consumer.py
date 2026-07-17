from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, regexp_replace, regexp_extract, input_file_name, when, lit
)
from pyspark.sql.types import DoubleType, StringType, StructType, StructField
from pyspark.ml.feature import VectorAssembler, StandardScalerModel
from pyspark.ml.clustering import KMeansModel

spark = (SparkSession.builder
         .appName("StreamingAnomalyDetection")
         .enableHiveSupport()
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# --------------------------------------------------------------
# 0) Reference : cluster minoritaire identifie lors du batch (Phase 8)
# --------------------------------------------------------------
MINORITY_CLUSTER = 0  # <-- valeur imprimee par pipeline_batch.py

colnames = [
    "date_mesure", "heure_mesure",
    "T1", "T2", "T3", "T4", "T5", "T6", "T7", "T8p1", "T8p2",
    "TAbluft", "TZuluft", "Volumenstrom", "Zuluft", "Abluft",
    "Foliendicke", "Fuellstand", "Geschwindigkeit", "Innendruck",
    "Rakelhoehe", "Ventilstellung"
]
sensor_cols = colnames[2:]

# Le streaming file source exige un schema explicite (pas d'inferSchema)
schema = StructType([StructField(c, StringType(), True) for c in colnames])

# --------------------------------------------------------------
# 1) Chargement des modeles entraines en Phase 5-8
# --------------------------------------------------------------
scaler_model = StandardScalerModel.load("hdfs://bd-master:9000/models/scaler_model")
kmeans_model = KMeansModel.load("hdfs://bd-master:9000/models/kmeans_model")

# --------------------------------------------------------------
# 2) Source streaming : dossier HDFS surveille
# --------------------------------------------------------------
stream_raw = (spark.readStream
              .option("sep", ";")
              .option("header", "false")
              .schema(schema)
              .csv("hdfs://bd-master:9000/streaming_input"))

stream_raw = stream_raw.filter(col("T1") != "T1")
stream_raw = stream_raw.withColumn("source_file", input_file_name())
stream_raw = stream_raw.withColumn(
    "fichier", regexp_extract(col("source_file"), r"([A-Za-z0-9]+)_\d+\.csv", 1)
)

for c in sensor_cols:
    stream_raw = stream_raw.withColumn(c, regexp_replace(col(c), ",", ".").cast(DoubleType()))


# --------------------------------------------------------------
# 3) Traitement de chaque micro-batch : nettoyage + vecteur +
#    normalisation + clustering + detection d'anomalie
# --------------------------------------------------------------
def process_batch(batch_df, batch_id):
    batch_df = batch_df.dropna(subset=sensor_cols)
    if batch_df.rdd.isEmpty():
        print(f"\n[batch {batch_id}] aucune donnee valide recue.", flush=True)
        return

    vectors = batch_df.groupBy("fichier").avg(*sensor_cols)
    for c in sensor_cols:
        vectors = vectors.withColumnRenamed(f"avg({c})", c)

    assembler = VectorAssembler(inputCols=sensor_cols, outputCol="features_raw")
    assembled = assembler.transform(vectors)
    scaled = scaler_model.transform(assembled)
    predicted = kmeans_model.transform(scaled)

    result = predicted.withColumn(
        "anomalie",
        when(col("cluster") == lit(MINORITY_CLUSTER), lit(True)).otherwise(lit(False))
    ).select("fichier", "cluster", "anomalie")

    print(f"\n===== Batch {batch_id} : {result.count()} fichier(s) traite(s) =====", flush=True)
    result.orderBy("fichier").show(50, truncate=False)

    result.write.mode("append").saveAsTable("resultats_streaming")


# --------------------------------------------------------------
# 4) Lancement du stream
# --------------------------------------------------------------
query = (stream_raw.writeStream
         .foreachBatch(process_batch)
         .outputMode("update")
         .option("checkpointLocation", "hdfs://bd-master:9000/streaming_checkpoint")
         .trigger(processingTime="30 seconds")
         .start())

query.awaitTermination()
