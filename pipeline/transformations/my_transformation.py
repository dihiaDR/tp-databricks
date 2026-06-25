yimport dlt
from pyspark.sql.functions import col, trim, when, lit, expr

# Chemin du volume où sont stockés les fichiers CSV
base_path = "/Volumes/workspace/ventes_db/tp_databricks/"


def lire_csv(nom_fichier, source):
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(base_path + nom_fichier)
        .withColumn("source", lit(source))
    )


@dlt.table(
    name="bronze_raw",
    comment="Table Bronze contenant toutes les données brutes issues des fichiers CSV"
)
def bronze_raw():

    clients = lire_csv("clients.csv", "clients")
    ventes = lire_csv("ventes.csv", "ventes")
    produits = lire_csv("produits.csv", "produits")
    commerciaux = lire_csv("commerciaux.csv", "commerciaux")
    concessionnaires = lire_csv("concessionnaires.csv", "concessionnaires")
    emails = lire_csv("emails.csv", "emails")

    bronze = (
        clients
        .unionByName(ventes, allowMissingColumns=True)
        .unionByName(produits, allowMissingColumns=True)
        .unionByName(commerciaux, allowMissingColumns=True)
        .unionByName(concessionnaires, allowMissingColumns=True)
        .unionByName(emails, allowMissingColumns=Tr. ue)
    )

    return bronze


@dlt.table(
    name="silver_all",
    comment="Table Silver nettoyée à partir de bronze_raw"
)
def silver_all():

    df = dlt.read("bronze_raw")

    # 1. Trim : enlever les espaces au début et à la fin
    for colonne in df.columns:
        df = df.withColumn(colonne, trim(col(colonne)))

    # 2. Remplacer les faux NULL par de vrais NULL
    for colonne in df.columns:
        df = df.withColumn(
            colonne,
            when(
                (col(colonne) == "NULL") |
                (col(colonne) == "null") |
                (col(colonne) == "None") |
                (col(colonne) == ""),
                None
            ).otherwise(col(colonne))
        )

    # 3. Cast des colonnes importantes
    df = (
        df
        .withColumn("customer_id", expr("try_cast(customer_id as int)"))
        .withColumn("product_id", expr("try_cast(product_id as int)"))
        .withColumn("dealership_id", expr("try_cast(dealership_id as int)"))
        .withColumn("sales_amount", expr("try_cast(sales_amount as double)"))
        .withColumn("sales_transaction_date", expr("try_cast(sales_transaction_date as timestamp)"))
        .withColumn("year", expr("try_cast(year as int)"))
        .withColumn("base_msrp", expr("try_cast(base_msrp as double)"))
        .withColumn("production_start_date", expr("try_cast(production_start_date as date)"))
        .withColumn("production_end_date", expr("try_cast(production_end_date as date)"))
    )

    # 4. Supprimer les lignes complètement vides
    df = df.dropna(how="all")

    return df


@dlt.table(
    name="ventes_par_client",
    comment="Table Gold : nombre de ventes et chiffre d'affaires par client"
)
def ventes_par_client():

    df = dlt.read("silver_all")

    ventes = df.filter(
        (col("source") == "ventes") &
        (col("customer_id").isNotNull())
    )

    result = (
        ventes
        .groupBy("customer_id")
        .agg(
            expr("count(*) as nombre_ventes"),
            expr("round(sum(sales_amount), 2) as ca_total")
        )
    )

    return result


@dlt.table(
    name="top_produits",
    comment="Table Gold : produits les plus vendus"
)
def top_produits():

    df = dlt.read("silver_all")

    ventes = df.filter(
        (col("source") == "ventes") &
        (col("product_id").isNotNull())
    )

    produits = df.filter(col("source") == "produits")

    result = (
        ventes.alias("v")
        .join(
            produits.alias("p"),
            col("v.product_id") == col("p.product_id"),
            "left"
        )
        .groupBy(
            col("v.product_id"),
            col("p.model"),
            col("p.product_type")
        )
        .agg(
            expr("count(*) as nombre_ventes"),
            expr("round(sum(v.sales_amount), 2) as ca_total")
        )
    )

    return result