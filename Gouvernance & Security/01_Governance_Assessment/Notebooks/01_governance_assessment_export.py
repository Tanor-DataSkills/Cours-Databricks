
# =================================================================================================================================================================================================================
"""                                                           DATABRICKS GOVERNANCE ASSESSMENT
                                                                  PHASE 1 - DISCOVERY EXPORT
                                                                    READ ONLY

# Objectif : Ce notebook Python permet: d'éxécuter les requêtes d'inventaire / Récupère les résultats / Gère les erreurs indépendamment par module / Produit les fichiers CSV / Ajoute un statut de collecte / 
# Conserve une trace de l'exécution.

Précautions avant production :

- Remplacer le chemin fictif par un Volume existant et autorisé.

- Vérifier les privilèges de lecture et d'écriture.

- Vérifier que le mode errorifexists est compatible avec la stratégie de conservation des exports.

- Protéger les inventaires de permissions, qui peuvent eux-mêmes constituer des informations sensibles.

- Ne pas exporter de valeurs métier ou de données personnelles inutiles.

- Ajouter une journalisation sécurisée des exécutions.

Ce notebook est une première version du collecteur. Les modules Lineage, Audit et Retention seront intégrés dans une deuxième version avec des contrôles de disponibilité spécifiques.
"""
# ==============================================================================================================================================================================================================

from datetime import datetime, timezone
from functools import reduce

# Configuration
ASSESSMENT_DATE = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

# Important:
# Configure an approved Unity Catalog Volume or an approved
# export destination before running this notebook.
OUTPUT_PATH = "/Volumes/<catalog>/<schema>/<volume>/assessment"

# Inventory queries
QUERIES = {
    "Catalog_Inventory": """
        SELECT *
        FROM system.information_schema.catalogs
        WHERE catalog_name <> '__databricks_internal'
    """,

    "Schema_Inventory": """
        SELECT *
        FROM system.information_schema.schemata
        WHERE catalog_name <> '__databricks_internal'
    """,

    "Table_Inventory": """
        SELECT *
        FROM system.information_schema.tables
        WHERE table_catalog <> '__databricks_internal'
    """,

    "Column_Inventory": """
        SELECT *
        FROM system.information_schema.columns
        WHERE table_catalog <> '__databricks_internal'
    """,

    "Table_Tags": """
        SELECT *
        FROM system.information_schema.table_tags
    """,

    "Column_Tags": """
        SELECT *
        FROM system.information_schema.column_tags
    """,

    "Table_Privileges": """
        SELECT *
        FROM system.information_schema.table_privileges
    """,

    "Schema_Privileges": """
        SELECT *
        FROM system.information_schema.schema_privileges
    """
}

# Collect inventory
execution_results = []

for module_name, query in QUERIES.items():

    try:
        print(f"Running {module_name}")

        df = spark.sql(query)

        count = df.count()

        file_path = (
            f"{OUTPUT_PATH}/"
            f"{ASSESSMENT_DATE}_"
            f"{module_name}.csv"
        )

        # CSV export, one file per module.
        # Overwrite is restricted to this assessment output path.
        (
            df.coalesce(1)
              .write
              .mode("errorifexists")
              .option("header", True)
              .csv(file_path)
        )

        execution_results.append({
            "module": module_name,
            "status": "SUCCESS",
            "record_count": count,
            "output_path": file_path,
            "error": None
        })

    except Exception as exc:

        execution_results.append({
            "module": module_name,
            "status": "FAILED",
            "record_count": 0,
            "output_path": None,
            "error": str(exc)[:1000]
        })

# Display execution report
execution_report = spark.createDataFrame(execution_results)

display(execution_report)

