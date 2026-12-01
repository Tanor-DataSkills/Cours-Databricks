/*=================================================================================================================================================================================================
                                    M07A : CATALOG PRIVILEGES - M07B : SCHEMA PRIVILEGES - M07C : TABLE PRIVILEGES - M07D : ROW FILTERS - M07E : COLUMN MASKS

Objectif : Ces cinq requêtes interrogent les tables système de Unity Catalog (system.information_schema) afin d'auditer les droits d'accès et les règles de sécurité fine des données. 
Dans un projet de gouvernance Databricks (où M07A à M07E correspondent typiquement à des contrôles d'audit ou points de contrôle de maturité), 
elles permettent de cartographier qui peut accéder à quoi et comment les données sensibles sont filtrées ou masquées.
C'est un module essentiel avant de définir l'ABAC.

Bonnes pratiques d'audit en gouvernance :
- Principe du moindre privilège : Repérer les grantee individuels (ex. j.dupont@entreprise.com dans M07C) alors que l'accès devrait passer par des groupes IdP (analysts_fr).
- Vérification de la chaîne d'accès : S'assurer qu'un SELECT sur une table (M07C) est bien accompagné de USE SCHEMA (M07B) et USE CATALOG (M07A) pour les groupes concernés.
- Couverture du masquage et du filtrage : Croiser M07C avec M07D et M07E pour vérifier que les tables contenant des données personnelles ou sensibles ont bien un filtre de lignes 
  ou un masque de colonnes actif, et auditer le code des fonctions référencées (filter_function, mask_function) pour s'assurer qu'aucun groupe privilégié n'est oublié ou mal nommé.

Les informations remontées permettront de construire : Une matrice utilisateur/groupe/objet / Une matrice de privilèges / Une liste des tables sensibles sans restriction identifiée

/ Une liste des objets ayant des Row Filters / Une liste des colonnes ayant des Column Masks.

Important : les vues de privilèges ne doivent pas être interprétées comme une photographie complète de tous les accès effectifs dans tous les cas. Il faut compléter l'analyse par les héritages de permissions, 
les groupes Entra ID, les identités de service et les bindings workspace/catalog.

La présence d'un privilège SELECT ne signifie pas automatiquement que l'utilisateur peut lire toutes les lignes et colonnes : les politiques de filtrage et masquage doivent aussi être évaluées.
======================================================================================================================================================================================================*/

-- =========================================================
-- M07A : CATALOG PRIVILEGES
-- =========================================================

SELECT *
FROM system.information_schema.catalog_privileges
ORDER BY catalog_name, grantee, privilege_type;

-- =========================================================
-- M07B : SCHEMA PRIVILEGES
-- =========================================================

SELECT *
FROM system.information_schema.schema_privileges
ORDER BY catalog_name, schema_name, grantee;

-- =========================================================
-- M07C : TABLE PRIVILEGES
-- =========================================================

SELECT *
FROM system.information_schema.table_privileges
ORDER BY
    table_catalog,
    table_schema,
    table_name,
    grantee;

-- =========================================================
-- M07D : ROW FILTERS
-- =========================================================

SELECT *
FROM system.information_schema.row_filters;

-- =========================================================
-- M07E : COLUMN MASKS
-- =========================================================

SELECT *
FROM system.information_schema.column_masks;
