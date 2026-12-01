
/*=================================================================================================================================================================================================
                                         M06A : CATALOG TAGS - M06B : SCHEMA TAGS - M06C : TABLE TAGS - M06C : TABLE TAGS - M06D : COLUMN TAGS

Objectif : Ce script constitue un socle d'audit et d'inventaire des métadonnées. Il permet d'extraire l'ensemble des tags posés à différents niveaux hiérarchiques du catalogue afin de contrôler la conformité, 
la classification des données (ex. PII, RGPD, confidentialite) et l'adoption des standards de gouvernance.

Contrôles à effectuer : 
À examiner : Tables sans tag / Colonnes sans classification / Tags non standardisés / Valeurs incohérentes / Tags métier manquants / Tags de sensibilité manquants.

Usage en gouvernance Databricks : 
======================================================================================================================================================================================================*/

-- =========================================================
-- M06A : CATALOG TAGS
-- =========================================================
SELECT *
FROM system.information_schema.catalog_tags
ORDER BY catalog_name, tag_name;

-- =========================================================
-- M06B : SCHEMA TAGS
-- =========================================================

SELECT *
FROM system.information_schema.schema_tags
ORDER BY catalog_name, schema_name, tag_name;

-- =========================================================
-- M06C : TABLE TAGS
-- =========================================================

SELECT *
FROM system.information_schema.table_tags
ORDER BY catalog_name, schema_name, table_name, tag_name;

-- =========================================================
-- M06D : COLUMN TAGS
-- =========================================================

SELECT *
FROM system.information_schema.column_tags
ORDER BY
    catalog_name,
    schema_name,
    table_name,
    column_name,
    tag_name;
