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

# Paramètres (cellule marquée « paramètres »)
MODE = "incremental"                            # "incremental" : nouveaux lots Bronze seulement ; "complet" : reconstruit Silver

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

TABLE_BRONZE_TX = "bronze_transactions"
TABLE_TX = "silver_transactions"
TABLE_REJETS = "silver_transactions_rejets"

# Valeurs admises après normalisation (minuscules, sans espaces)
VALEURS_ADMISES = {
    "canal": ["agent", "application", "ussd"],
    "type_operation": ["depot", "retrait", "transfert", "paiement_marchand", "paiement_facture", "achat_credit"],
    "statut": ["reussie", "echouee"],
}

def lignes_ajoutees(table, version_avant=-1):
    """Lignes ajoutées par la dernière écriture, lues dans l'historique Delta (0 si aucune nouvelle version)."""
    derniere = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()
    if derniere["version"] == version_avant:     # un MERGE sans rien à insérer ne crée pas de version
        return 0
    m = derniere["operationMetrics"]
    return int(m.get("numTargetRowsInserted", m.get("numOutputRows", 0)))

def fusionner(df, table, cle):
    """Crée la table au premier passage ; ensuite, insère seulement les lignes dont la clé est absente."""
    if not spark.catalog.tableExists(table):
        df.write.format("delta").saveAsTable(table)
        return lignes_ajoutees(table)
    version_avant = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]
    condition = " AND ".join(f"cible.{c} = source.{c}" for c in cle)
    (DeltaTable.forName(spark, table).alias("cible")
        .merge(df.alias("source"), condition)
        .whenNotMatchedInsertAll()
        .execute())
    return lignes_ajoutees(table, version_avant)

print(f"Mode : {MODE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Référentiels : typage et nettoyage des espaces, reconstruits entièrement (petits volumes)
TYPES_REFERENTIELS = {
    "zones": {"latitude": "double", "longitude": "double", "population_2021": "bigint", "est_abidjan": "boolean"},
    "clients": {"niveau_kyc": "int", "date_inscription": "date"},
    "agents": {"date_ouverture": "date"},
    "marchands": {},
}
for nom, types in TYPES_REFERENTIELS.items():
    bronze_ref = spark.table(f"bronze_{nom}")
    colonnes = [c for c in bronze_ref.columns if not c.startswith("_")]          # sans les colonnes techniques
    silver_ref = (bronze_ref
                  .select([F.trim(c).cast(types.get(c, "string")).alias(c) for c in colonnes])
                  .withColumn("_date_traitement", F.current_timestamp()))
    (silver_ref.write.format("delta").mode("overwrite")
        .option("overwriteSchema", True).saveAsTable(f"silver_{nom}"))
    print(f"silver_{nom:<14} {lignes_ajoutees(f'silver_{nom}'):>8,} lignes")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Lots Bronze à traiter : les exécutions Bronze pas encore passées en Silver
if MODE == "complet":
    for table in (TABLE_TX, TABLE_REJETS):
        spark.sql(f"DROP TABLE IF EXISTS {table}")

# Un lot est « traité » quand ses transactions valides sont en Silver (écrites en dernier, cellule 6)
deja = set()
if spark.catalog.tableExists(TABLE_TX):
    deja = {r[0] for r in spark.table(TABLE_TX).select("_id_execution_bronze").distinct().collect()}

bronze = spark.table(TABLE_BRONZE_TX)
lots_bronze = {r[0] for r in bronze.select("_id_execution").distinct().collect()}
a_traiter = sorted(lots_bronze - deja)
lot = bronze.where(F.col("_id_execution").isin(a_traiter))
print(f"{len(lots_bronze)} lots en Bronze | {len(deja)} déjà traités | {len(a_traiter)} à traiter")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 1. Dédoublonnage : une seule ligne par transaction_id, la première livrée
premiere = Window.partitionBy("transaction_id").orderBy("_date_ingestion", "_fichier_source")
lot = lot.withColumn("_rang", F.row_number().over(premiere)).where(F.col("_rang") == 1)

# 2. Typage et normalisation (on garde les valeurs brutes utiles au diagnostic)
lot = lot.select(
    "transaction_id",
    F.to_timestamp("horodatage").alias("horodatage"),
    F.trim("client_id").alias("client_id"),
    F.lower(F.trim("type_operation")).alias("type_operation"),
    F.col("montant").cast("bigint").alias("montant"),
    F.col("frais_client").cast("bigint").alias("frais_client"),
    F.col("commission_marchand").cast("bigint").alias("commission_marchand"),
    F.lower(F.trim("canal")).alias("canal"),
    F.lower(F.trim("statut")).alias("statut"),
    F.trim("agent_id").alias("agent_id"),
    F.trim("marchand_id").alias("marchand_id"),
    F.trim("destinataire_client_id").alias("destinataire_client_id"),
    F.col("horodatage").alias("horodatage_brut"),
    F.col("montant").alias("montant_brut"),
    "_fichier_source",
    "_date_fichier",
    F.col("_id_execution").alias("_id_execution_bronze"),
)

# 3. Motif de rejet : la première règle violée, ou NULL si la ligne est valide
def hors_liste(colonne):
    return ~F.coalesce(F.col(colonne).isin(VALEURS_ADMISES[colonne]), F.lit(False))

motif = (F.when(F.col("montant_brut").isNull(), "montant_manquant")
          .when(F.col("montant").isNull(), "montant_invalide")
          .when(F.col("horodatage").isNull(), "horodatage_invalide")
          .when(hors_liste("canal"), "canal_inconnu")
          .when(hors_liste("type_operation"), "type_inconnu")
          .when(hors_liste("statut"), "statut_inconnu"))

# 4. Client connu ? (jointure gauche sur le référentiel, diffusé à tous les nœuds)
clients_connus = spark.table("silver_clients").select("client_id", F.lit(True).alias("client_connu"))
lot = (lot.join(F.broadcast(clients_connus), "client_id", "left")
          .withColumn("client_connu", F.coalesce("client_connu", F.lit(False)))
          .withColumn("motif_rejet", motif)
          .withColumn("date_transaction", F.to_date("horodatage"))
          .withColumn("est_arrivee_tardive", F.col("date_transaction") < F.col("_date_fichier"))
          .withColumn("_date_traitement", F.current_timestamp()))

COLONNES_SILVER = ["transaction_id", "horodatage", "date_transaction", "client_id", "client_connu",
                   "type_operation", "montant", "frais_client", "commission_marchand", "canal", "statut",
                   "agent_id", "marchand_id", "destinataire_client_id", "est_arrivee_tardive",
                   "_fichier_source", "_date_fichier", "_id_execution_bronze", "_date_traitement"]
COLONNES_REJETS = ["transaction_id", "motif_rejet", "horodatage_brut", "client_id", "type_operation",
                   "montant_brut", "canal", "statut", "_fichier_source", "_date_fichier",
                   "_id_execution_bronze", "_date_traitement"]
valides = lot.where(F.col("motif_rejet").isNull()).select(COLONNES_SILVER)
rejets = lot.where(F.col("motif_rejet").isNotNull()).select(COLONNES_REJETS)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if a_traiter:
    n_rejets = fusionner(rejets, TABLE_REJETS, ["transaction_id", "motif_rejet"])
    n_valides = fusionner(valides, TABLE_TX, ["transaction_id"])
    print(f"{TABLE_TX}: {n_valides:,} lignes ajoutées | {TABLE_REJETS}: {n_rejets:,} lignes ajoutées")
else:
    print("Aucun nouveau lot Bronze : rien à traiter.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Contrôle : les défauts corrigés ont disparu, les autres sont isolés ou signalés.
silver = spark.table(TABLE_TX)
m = silver.agg(
    F.count("*").alias("lignes"),
    (F.count("*") - F.countDistinct("transaction_id")).alias("doublons"),
    F.sum(F.col("montant").isNull().cast("int")).alias("montants_vides"),
    F.sum(hors_liste("canal").cast("int")).alias("canaux_hors_liste"),
    F.sum((~F.col("client_connu")).cast("int")).alias("clients_inconnus"),
    F.sum(F.col("est_arrivee_tardive").cast("int")).alias("arrivees_tardives"),
).first().asDict()
motifs = {r["motif_rejet"]: r["count"] for r in spark.table(TABLE_REJETS).groupBy("motif_rejet").count().collect()}
n_rejets_total = sum(motifs.values())
ids_bronze = spark.table(TABLE_BRONZE_TX).select("transaction_id").distinct().count()

attendu = {r["anomalie"]: r["count"] for r in
           spark.read.option("header", True).csv("Files/landing/verite_qualite/anomalies.csv")
                .groupBy("anomalie").count().collect()}

controles = [
    ("lignes = transactions distinctes - rejets", ids_bronze - n_rejets_total, m["lignes"]),
    ("doublons restants", 0, m["doublons"]),
    ("montants vides restants", 0, m["montants_vides"]),
    ("canaux hors liste", 0, m["canaux_hors_liste"]),
    ("rejets montant_manquant", attendu.get("montant_manquant", 0), motifs.get("montant_manquant", 0)),
    ("clients inconnus signalés", attendu.get("client_inconnu", 0), m["clients_inconnus"]),
    ("arrivées tardives signalées", attendu.get("arrivee_tardive", 0), m["arrivees_tardives"]),
]
print(f"{m['lignes']:,} lignes en Silver | rejets par motif : {motifs}")
for libelle, a, o in controles:
    print(f"{libelle:<42} attendu {a:>9,} | obtenu {o:>9,} | {'OK' if a == o else 'ÉCART'}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
