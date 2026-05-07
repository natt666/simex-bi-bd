from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Crear sesión Spark
spark = SparkSession.builder \
    .appName("InitTables") \
    .enableHiveSupport() \
    .getOrCreate()

print("🔄 Cargando datos del CSV...")
df = spark.read.csv("/opt/spark/datos/commodity_trade_statistics_data.csv", header=True, inferSchema=True)
df_clean = df.dropna(subset=['country_or_area', 'year', 'trade_usd', 'flow'])

print("📊 Creando tabla: rutas_comerciales...")
rutas = df_clean.filter(F.col('flow') == 'Export') \
    .groupBy('country_or_area', 'year', 'category').agg(
        F.sum('trade_usd').alias('valor_total'),
        F.sum('weight_kg').alias('peso_total'),
        F.count('*').alias('num_envios')
    ).withColumn('valor_por_kg', F.col('valor_total') / F.col('peso_total'))
rutas.write.mode("overwrite").saveAsTable("default.rutas_comerciales")

print("📊 Creando tabla: balance_comercial...")
balance = df_clean.groupBy('country_or_area', 'year', 'flow').agg(
    F.sum('weight_kg').alias('peso_total')
).groupBy('country_or_area', 'year').pivot('flow').sum('peso_total')
balance.write.mode("overwrite").saveAsTable("default.balance_comercial")

print("📊 Creando tabla: rentabilidad_mercaderia...")
rent = df_clean.groupBy('commodity', 'category').agg(
    F.sum('trade_usd').alias('valor_total'),
    F.sum('weight_kg').alias('peso_total'),
    F.count('*').alias('transacciones')
).withColumn('valor_por_kg', F.col('valor_total') / F.col('peso_total')) \
    .orderBy(F.desc('valor_por_kg'))
rent.write.mode("overwrite").saveAsTable("default.rentabilidad_mercaderia")

print("✅ Tablas creadas exitosamente:")
spark.sql("SHOW TABLES").show()

spark.stop()