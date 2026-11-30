# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "7e88a803-31b1-419e-98cf-23781e2529dc",
# META       "default_lakehouse_name": "lh_mobile_money",
# META       "default_lakehouse_workspace_id": "1524f296-0a79-4523-82cb-29ff62fffbe0",
# META       "known_lakehouses": [
# META         {
# META           "id": "7e88a803-31b1-419e-98cf-23781e2529dc"
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

# Paramètres (cellule marquée « paramètres » : un pipeline pourra les surcharger)
DATE_MAX = ""                         # passage 1 du test ; remettre "" ensuite (vide = tout)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import glob
import re
import uuid
from datetime import date, datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

LANDING = "Files/landing"                       # chemin relatif au Lakehouse par défaut (lu par Spark)
MONTAGE = "/lakehouse/default/"                 # le même Lakehouse vu comme un dossier local (lu par Python)
REFERENTIELS = ["zones", "clients", "agents", "marchands"]
TABLE_TX = "bronze_transactions"
TABLE_JOURNAL = "bronze_journal_ingestion"

COLONNES_TX = ["transaction_id", "horodatage", "client_id", "type_operation", "montant", "frais_client",
               "commission_marchand", "canal", "statut", "agent_id", "marchand_id", "destinataire_client_id"]
SCHEMA_TX = StructType([StructField(c, StringType(), True) for c in COLONNES_TX])   # tout en texte : rien ne se perd

ID_EXECUTION = str(uuid.uuid4())                # identifiant unique de ce passage
journal = []                                    # une ligne par table chargée, écrite à la fin

def ajouter_metadonnees(df):
    """Ajoute les colonnes techniques de traçabilité à un DataFrame lu depuis des fichiers."""
    return (df.withColumn("_fichier_source", F.col("_metadata.file_path"))
              .withColumn("_date_ingestion", F.current_timestamp())
              .withColumn("_id_execution", F.lit(ID_EXECUTION)))

def lignes_ecrites(table):
    """Nombre de lignes écrites par la dernière opération sur la table, lu dans l'historique Delta."""
    derniere = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()
    return int(derniere["operationMetrics"]["numOutputRows"])

print(f"Exécution {ID_EXECUTION} | plafond : {DATE_MAX or 'aucun'}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for nom in REFERENTIELS:
    debut = datetime.now(timezone.utc)
    table = f"bronze_{nom}"
    df = spark.read.option("header", True).csv(f"{LANDING}/referentiels/{nom}.csv")   # sans schéma : tout en texte
    (ajouter_metadonnees(df)
        .write.format("delta")
        .mode("overwrite")                       # instantané complet : on remplace tout
        .option("overwriteSchema", True)         # le référentiel peut gagner une colonne
        .saveAsTable(table))
    n = lignes_ecrites(table)
    journal.append((ID_EXECUTION, table, "complet", 1, n, debut, datetime.now(timezone.utc)))
    print(f"{table:<20} {n:>8,} lignes (chargement complet)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 1. Inventaire des fichiers livrés : {date de livraison: chemin relatif}
disponibles = {}
for chemin in glob.glob(f"{MONTAGE}{LANDING}/transactions/*/*/*/transactions_*.csv"):
    jour = datetime.strptime(re.search(r"transactions_(\d{8})\.csv$", chemin).group(1), "%Y%m%d").date()
    disponibles[jour] = chemin.removeprefix(MONTAGE)
if DATE_MAX:
    disponibles = {j: c for j, c in disponibles.items() if j <= date.fromisoformat(DATE_MAX)}

# 2. Dates déjà présentes en Bronze (l'état est dans la table elle-même)
if spark.catalog.tableExists(TABLE_TX):
    deja = {r["_date_fichier"] for r in spark.table(TABLE_TX).select("_date_fichier").distinct().collect()}
else:
    deja = set()

# 3. À ingérer : livré mais pas encore chargé
nouveaux = sorted(set(disponibles) - deja)
print(f"{len(disponibles)} fichiers livrés | {len(deja)} déjà en Bronze | {len(nouveaux)} à ingérer"
      + (f" ({nouveaux[0]} → {nouveaux[-1]})" if nouveaux else ""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if nouveaux:
    debut = datetime.now(timezone.utc)
    mode = "incrémental" if deja else "initial"
    df_tx = (spark.read
             .option("header", True)
             .option("enforceSchema", False)     # vérifie l'en-tête de chaque fichier contre le schéma
             .schema(SCHEMA_TX)
             .csv([disponibles[j] for j in nouveaux]))
    df_tx = (ajouter_metadonnees(df_tx)
             .withColumn("_date_fichier",
                         F.to_date(F.regexp_extract("_fichier_source", r"transactions_(\d{8})\.csv$", 1), "yyyyMMdd")))
    df_tx.write.format("delta").mode("append").saveAsTable(TABLE_TX)   # un seul commit pour tout le lot
    n = lignes_ecrites(TABLE_TX)
    journal.append((ID_EXECUTION, TABLE_TX, mode, len(nouveaux), n, debut, datetime.now(timezone.utc)))
    print(f"{TABLE_TX}: {n:,} lignes ajoutées depuis {len(nouveaux)} fichiers ({mode})")
else:
    print("Aucun nouveau fichier : rien à ingérer.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SCHEMA_JOURNAL = ("id_execution string, table_cible string, mode string, nb_fichiers int, "
                  "nb_lignes long, debut timestamp, fin timestamp")
if journal:
    spark.createDataFrame(journal, SCHEMA_JOURNAL).write.format("delta").mode("append").saveAsTable(TABLE_JOURNAL)
display(spark.table(TABLE_JOURNAL).orderBy(F.desc("debut")).limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Contrôle de complétude : Bronze doit contenir tous les défauts, ni corrigés ni perdus.
bronze = spark.table(TABLE_TX)
mesure = bronze.agg(
    F.count("*").alias("lignes"),
    F.countDistinct("_date_fichier").alias("fichiers"),
    (F.count("*") - F.countDistinct("transaction_id")).alias("doublon"),
    F.sum(F.col("montant").isNull().cast("int")).alias("montant_manquant"),
    F.sum((F.col("canal") != F.lower(F.trim("canal"))).cast("int")).alias("canal_mal_formate"),
    F.sum((F.to_date("horodatage") != F.col("_date_fichier")).cast("int")).alias("arrivee_tardive"),
).first().asDict()
mesure["client_inconnu"] = bronze.join(spark.table("bronze_clients"), "client_id", "left_anti").count()

# Vérité terrain qualité : sert uniquement à mesurer
attendu = {r["anomalie"]: r["count"] for r in
           spark.read.option("header", True).csv(f"{LANDING}/verite_qualite/anomalies.csv")
                .groupBy("anomalie").count().collect()}

print(f"{mesure['lignes']:,} lignes · {mesure['fichiers']} fichiers")
for defaut, nb in sorted(attendu.items()):
    print(f"{defaut:<20} attendu {nb:>6,} | en Bronze {mesure[defaut]:>6,} | {'OK' if nb == mesure[defaut] else 'ÉCART'}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
