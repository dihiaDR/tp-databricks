# Databricks notebook source
# Chemin du dossier où les fichiers CSV ont été déposés
base_path = "/Volumes/workspace/default/tp_test/TP2"

# Schéma cible pour les tables Bronze
bronze_schema = "workspace.olist_bronze"

# Source métier
source_system = "kaggle_olist"

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit, col

# COMMAND ----------

def load_csv_to_bronze(file_name, table_name):
    """
    Charge un fichier CSV depuis le volume Databricks
    et l'écrit en table Delta dans la couche Bronze.
    """

    file_path = f"{base_path}/{file_name}"
    full_table_name = f"{bronze_schema}.{table_name}"

    print(f"Chargement du fichier : {file_path}")
    print(f"Création de la table : {full_table_name}")

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .option("multiLine", True)
        .option("escape", "\"")
        .csv(file_path)
    )

    df_bronze = (
        df
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source_file", col("_metadata.file_path"))
        .withColumn("source_system", lit(source_system))
    )

    (
        df_bronze.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", True)
        .saveAsTable(full_table_name)
    )

    print(f"Table créée avec succès : {full_table_name}")
    print(f"Nombre de lignes chargées : {df_bronze.count()}")

# COMMAND ----------

files_to_load = [
    ("olist_customers_dataset.csv", "bronze_customers"),
    ("olist_geolocation_dataset.csv", "bronze_geolocation"),
    ("olist_order_items_dataset.csv", "bronze_order_items"),
    ("olist_order_payments_dataset.csv", "bronze_order_payments"),
    ("olist_order_reviews_dataset.csv", "bronze_order_reviews"),
    ("olist_orders_dataset.csv", "bronze_orders"),
    ("olist_products_dataset.csv", "bronze_products"),
    ("olist_sellers_dataset.csv", "bronze_sellers"),
    ("product_category_name_translation.csv", "bronze_product_category_translation")
]

for file_name, table_name in files_to_load:
    load_csv_to_bronze(file_name, table_name)

# COMMAND ----------

# MAGIC %md
# MAGIC # Contrôle de volumétrie de la couche Bronze
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'bronze_customers' AS table_name, COUNT(*) AS row_count FROM workspace.olist_bronze.bronze_customers
# MAGIC UNION ALL
# MAGIC SELECT 'bronze_geolocation', COUNT(*) FROM workspace.olist_bronze.bronze_geolocation
# MAGIC UNION ALL
# MAGIC SELECT 'bronze_order_items', COUNT(*) FROM workspace.olist_bronze.bronze_order_items
# MAGIC UNION ALL
# MAGIC SELECT 'bronze_order_payments', COUNT(*) FROM workspace.olist_bronze.bronze_order_payments
# MAGIC UNION ALL
# MAGIC SELECT 'bronze_order_reviews', COUNT(*) FROM workspace.olist_bronze.bronze_order_reviews
# MAGIC UNION ALL
# MAGIC SELECT 'bronze_orders', COUNT(*) FROM workspace.olist_bronze.bronze_orders
# MAGIC UNION ALL
# MAGIC SELECT 'bronze_products', COUNT(*) FROM workspace.olist_bronze.bronze_products
# MAGIC UNION ALL
# MAGIC SELECT 'bronze_sellers', COUNT(*) FROM workspace.olist_bronze.bronze_sellers
# MAGIC UNION ALL
# MAGIC SELECT 'bronze_product_category_translation', COUNT(*) FROM workspace.olist_bronze.bronze_product_category_translation
# MAGIC ORDER BY table_name;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL workspace.olist_bronze.bronze_customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.olist_bronze.bronze_customers;

# COMMAND ----------

# MAGIC %md
# MAGIC # Étape 2 — Analyse des schémas Bronze avant nettoyage Silver

# COMMAND ----------

bronze_tables = [
    "bronze_customers",
    "bronze_geolocation",
    "bronze_order_items",
    "bronze_order_payments",
    "bronze_order_reviews",
    "bronze_orders",
    "bronze_products",
    "bronze_sellers",
    "bronze_product_category_translation"
]

for table in bronze_tables:
    full_table_name = f"workspace.olist_bronze.{table}"
    df = spark.table(full_table_name)

    print("=" * 80)
    print(f"TABLE : {full_table_name}")
    print("=" * 80)

    df.printSchema()

    print(f"Nombre de colonnes : {len(df.columns)}")
    print(f"Nombre de lignes : {df.count()}")

# COMMAND ----------

from pyspark.sql import Row

schema_rows = []

for table in bronze_tables:
    full_table_name = f"workspace.olist_bronze.{table}"
    df = spark.table(full_table_name)

    for field in df.schema.fields:
        schema_rows.append(
            Row(
                table_name=table,
                column_name=field.name,
                data_type=str(field.dataType),
                nullable=field.nullable
            )
        )

schema_summary_df = spark.createDataFrame(schema_rows)

display(schema_summary_df)

# COMMAND ----------

from pyspark.sql.functions import col, sum as spark_sum, when

def null_count_by_table(table_name):
    full_table_name = f"workspace.olist_bronze.{table_name}"
    df = spark.table(full_table_name)

    total_rows = df.count()

    null_exprs = [
        spark_sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
        for c in df.columns
    ]

    nulls_df = df.select(null_exprs)

    display(nulls_df)

    print(f"Table analysée : {full_table_name}")
    print(f"Nombre total de lignes : {total_rows}")

null_count_by_table("bronze_orders")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   COUNT(DISTINCT order_id) AS distinct_order_id,
# MAGIC   COUNT(DISTINCT customer_id) AS distinct_customer_id,
# MAGIC   SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) AS null_order_id,
# MAGIC   SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS null_customer_id
# MAGIC FROM workspace.olist_bronze.bronze_orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   COUNT(DISTINCT customer_id) AS distinct_customer_id,
# MAGIC   COUNT(DISTINCT customer_unique_id) AS distinct_customer_unique_id,
# MAGIC   SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS null_customer_id,
# MAGIC   SUM(CASE WHEN customer_unique_id IS NULL THEN 1 ELSE 0 END) AS null_customer_unique_id
# MAGIC FROM workspace.olist_bronze.bronze_customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   COUNT(DISTINCT order_id) AS distinct_order_id,
# MAGIC   COUNT(DISTINCT product_id) AS distinct_product_id,
# MAGIC   COUNT(DISTINCT seller_id) AS distinct_seller_id,
# MAGIC   SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) AS null_order_id,
# MAGIC   SUM(CASE WHEN product_id IS NULL THEN 1 ELSE 0 END) AS null_product_id,
# MAGIC   SUM(CASE WHEN seller_id IS NULL THEN 1 ELSE 0 END) AS null_seller_id
# MAGIC FROM workspace.olist_bronze.bronze_order_items;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   COUNT(DISTINCT order_id) AS distinct_order_id,
# MAGIC   SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) AS null_order_id,
# MAGIC   SUM(CASE WHEN payment_value IS NULL THEN 1 ELSE 0 END) AS null_payment_value,
# MAGIC   SUM(CASE WHEN payment_value < 0 THEN 1 ELSE 0 END) AS negative_payment_value
# MAGIC FROM workspace.olist_bronze.bronze_order_payments;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   COUNT(DISTINCT review_id) AS distinct_review_id,
# MAGIC   COUNT(DISTINCT order_id) AS distinct_order_id,
# MAGIC   SUM(CASE WHEN review_score IS NULL THEN 1 ELSE 0 END) AS null_review_score,
# MAGIC   SUM(CASE WHEN review_score < 1 OR review_score > 5 THEN 1 ELSE 0 END) AS invalid_review_score
# MAGIC FROM workspace.olist_bronze.bronze_order_reviews;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   order_status,
# MAGIC   COUNT(*) AS total_orders
# MAGIC FROM workspace.olist_bronze.bronze_orders
# MAGIC GROUP BY order_status
# MAGIC ORDER BY total_orders DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   payment_type,
# MAGIC   COUNT(*) AS total_payments,
# MAGIC   ROUND(SUM(payment_value), 2) AS total_payment_value
# MAGIC FROM workspace.olist_bronze.bronze_order_payments
# MAGIC GROUP BY payment_type
# MAGIC ORDER BY total_payment_value DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   review_score,
# MAGIC   COUNT(*) AS total_reviews
# MAGIC FROM workspace.olist_bronze.bronze_order_reviews
# MAGIC GROUP BY review_score
# MAGIC ORDER BY review_score;