# Databricks notebook source
base_autoloader_path = "/Volumes/workspace/default/tp_test/autoloader"
orders_input_path = f"{base_autoloader_path}/orders_input"
orders_schema_path = f"{base_autoloader_path}/orders_schema"
orders_checkpoint_path = f"{base_autoloader_path}/orders_checkpoint"

dbutils.fs.mkdirs(orders_input_path)
dbutils.fs.mkdirs(orders_schema_path)
dbutils.fs.mkdirs(orders_checkpoint_path)

print("Dossiers Auto Loader créés.")




orders_sample_1 = (
    spark.table("workspace.olist_bronze.bronze_orders")
    .limit(1000)
)

(
    orders_sample_1
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("header", True)
    .csv(f"{orders_input_path}/batch_1")
)

print("Premier batch orders créé.")

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, col, lit

df_orders_autoloader = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", orders_schema_path)
    .option("header", True)
    .load(orders_input_path)
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("source_system", lit("kaggle_olist_autoloader"))
)

query = (
    df_orders_autoloader.writeStream
    .format("delta")
    .option("checkpointLocation", orders_checkpoint_path)
    .trigger(availableNow=True)
    .toTable("workspace.olist_bronze.bronze_orders_autoloader")
)

query.awaitTermination()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_rows
# MAGIC FROM workspace.olist_bronze.bronze_orders_autoloader;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.olist_bronze.bronze_orders_autoloader
# MAGIC LIMIT 10;

# COMMAND ----------

orders_sample_2 = (
    spark.table("workspace.olist_bronze.bronze_orders")
    .limit(1500)
    .subtract(
        spark.table("workspace.olist_bronze.bronze_orders").limit(1000)
    )
)

(
    orders_sample_2
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("header", True)
    .csv(f"{orders_input_path}/batch_2")
)

print("Deuxième batch orders créé.")

# COMMAND ----------

query = (
    df_orders_autoloader.writeStream
    .format("delta")
    .option("checkpointLocation", orders_checkpoint_path)
    .trigger(availableNow=True)
    .toTable("workspace.olist_bronze.bronze_orders_autoloader")
)

query.awaitTermination()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_rows
# MAGIC FROM workspace.olist_bronze.bronze_orders_autoloader;

# COMMAND ----------

# MAGIC %md
# MAGIC Une ingestion incrémentale a été simulée avec Auto Loader. Un premier batch de 1000 commandes a été déposé dans un dossier d’entrée, puis chargé dans une table Delta Bronze. Un second batch de 500 commandes a ensuite été ajouté. Grâce au checkpoint, Auto Loader a uniquement traité les nouveaux fichiers sans réingérer les fichiers déjà chargés. La table finale contient donc 1500 lignes, ce qui confirme le bon fonctionnement de l’ingestion incrémentale.

# COMMAND ----------

from pyspark.sql.functions import lit

orders_sample_3 = (
    spark.table("workspace.olist_bronze.bronze_orders")
    .limit(2000)
    .subtract(
        spark.table("workspace.olist_bronze.bronze_orders").limit(1500)
    )
    .withColumn("sales_channel", lit("marketplace"))
)

(
    orders_sample_3
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("header", True)
    .csv(f"{orders_input_path}/batch_3")
)

print("Troisième batch avec nouvelle colonne créé.")

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit

df_orders_autoloader_evolution = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", orders_schema_path)
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("header", True)
    .load(orders_input_path)
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("source_system", lit("kaggle_olist_autoloader"))
)

query = (
    df_orders_autoloader_evolution.writeStream
    .format("delta")
    .option("checkpointLocation", orders_checkpoint_path)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable("workspace.olist_bronze.bronze_orders_autoloader")
)

query.awaitTermination()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_rows
# MAGIC FROM workspace.olist_bronze.bronze_orders_autoloader;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE workspace.olist_bronze.bronze_orders_autoloader;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   order_id,
# MAGIC   customer_id,
# MAGIC   order_status,
# MAGIC   sales_channel
# MAGIC FROM workspace.olist_bronze.bronze_orders_autoloader
# MAGIC WHERE sales_channel IS NOT NULL
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC Une évolution de schéma a été simulée en ajoutant une nouvelle colonne sales_channel dans un troisième batch de données. Auto Loader a été configuré avec le mode addNewColumns afin de détecter automatiquement cette nouvelle colonne. L’écriture Delta a également été configurée avec mergeSchema afin d’autoriser l’ajout de colonnes dans la table cible. Après relance du flux, la table bronze_orders_autoloader contient 2000 lignes et intègre la nouvelle colonne sales_channel.

# COMMAND ----------

# MAGIC %md
# MAGIC Lors de l’arrivée du troisième batch, Auto Loader a détecté une nouvelle colonne sales_channel et a levé une UnknownFieldException. Ce comportement est attendu : le flux détecte d’abord le nouveau champ et met à jour le schéma dans le schemaLocation. Une relance du flux permet ensuite de traiter correctement le fichier avec le nouveau schéma.

# COMMAND ----------

