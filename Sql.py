from pyspark.sql import SparkSession
from pyspark.sql.functions import year, to_date

# Initialisation de la session Spark
spark = SparkSession.builder \
    .appName("IncidentsAnalysis") \
    .getOrCreate()

# Chargement des données CSV avec header
df = spark.read.option("header", "true").csv("./incidents.csv")

# Conversion de la colonne date en type Date
df = df.withColumn("date", to_date("date", "yyyy-MM-dd"))

# Création de la vue temporaire pour Spark SQL
df.createOrReplaceTempView("incidents")

# 1. Nombre d'incidents par service
result1 = spark.sql("""
    SELECT service, COUNT(*) as nombre_incidents
    FROM incidents
    GROUP BY service
    ORDER BY nombre_incidents DESC
""")
result1.show()

# 2. Les deux années avec le plus d'incidents
result2 = spark.sql("""
    SELECT year(date) as annee, COUNT(*) as nombre_incidents
    FROM incidents
    GROUP BY annee
    ORDER BY nombre_incidents DESC
    LIMIT 2
""")
result2.show()

# Arrêt de la session Spark
spark.stop()