-- Table externe Hive pointant directement sur les 23 fichiers CSV stockés dans HDFS
-- (/data/capteurs). Toutes les colonnes de capteurs sont en STRING car les valeurs
-- utilisent la virgule decimale (ex: 23,6) ; la conversion en DOUBLE se fait dans Spark.

CREATE EXTERNAL TABLE capteurs (
  date_mesure STRING,
  heure_mesure STRING,
  T1 STRING, T2 STRING, T3 STRING, T4 STRING, T5 STRING, T6 STRING, T7 STRING,
  T8p1 STRING, T8p2 STRING, TAbluft STRING, TZuluft STRING, Volumenstrom STRING,
  Zuluft STRING, Abluft STRING, Foliendicke STRING, Fuellstand STRING,
  Geschwindigkeit STRING, Innendruck STRING, Rakelhoehe STRING, Ventilstellung STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ';'
STORED AS TEXTFILE
LOCATION '/data/capteurs'
TBLPROPERTIES ("skip.header.line.count"="1");

-- Verification
SHOW TABLES;
DESCRIBE capteurs;
SELECT COUNT(*) FROM capteurs;

-- Requetes d'exploitation des resultats produits par pipeline_batch.py
SELECT * FROM resultats_clustering ORDER BY fichier;

SELECT fichier, COUNT(*) AS nb_detections,
       SUM(CASE WHEN anomalie THEN 1 ELSE 0 END) AS nb_anomalies
FROM resultats_streaming
GROUP BY fichier
ORDER BY fichier;
