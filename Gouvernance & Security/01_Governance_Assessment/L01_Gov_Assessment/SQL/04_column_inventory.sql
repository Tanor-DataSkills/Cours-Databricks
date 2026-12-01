
/*==============================================================================================================================================================================================
                                                                         M05 : COLUMN INVENTORY

Objectif : interroge le catalogue système Unity Catalog de Databricks (system.information_schema.columns) pour produire un inventaire exhaustif des colonnes sur l'ensemble des catalogues accessibles par l'utilisateur (hors objets internes Databricks).

Contrôles à effectuer : 
Catalog sans description / Catalog sans propriétaire clairement identifié / Catalogs techniques non documentés / Catalogs de production / Catalogs de développement ou de test
/ Catalogs contenant des données fournisseurs ou sensibles.
Ne déduisez pas le caractère production d'un catalog uniquement à partir de son nom. Faites valider son environnement par le responsable de plateforme.

Usage en gouvernance Databricks : 
Cette requête sert typiquement à détecter :

Des schémas sans commentaire (COMMENT IS NULL), révélant un manque de documentation / Des propriétaires individuels (prenom.nom@entreprise.com) au lieu de groupes (data-eng-leads, finops-admins), posant un risque lors des départs ou changements d'équipe.
/ Des schémas orphelins ou obsolètes (CREATED ancien et LAST_ALTERED figé, ou schémas dev/test laissés en production).
ie: Lecture rapide de cette simulation : lakehouse_bronze.tmp_test_marie cumule plusieurs signaux de gouvernance à traiter (nommage temporaire en zone Bronze, propriétaire individuel et absence de commentaire), 
tandis que analytics_prod.marketing nécessite simplement l'ajout d'un COMMENT
======================================================================================================================================================================================================*/


SELECT
    TABLE_CATALOG,
    TABLE_SCHEMA,
    TABLE_NAME,
    COLUMN_NAME,
    ORDINAL_POSITION,
    DATA_TYPE,
    FULL_DATA_TYPE,
    IS_NULLABLE,
    COLUMN_DEFAULT,
    COMMENT
FROM system.information_schema.columns
WHERE TABLE_CATALOG <> '__databricks_internal'
ORDER BY
    TABLE_CATALOG,
    TABLE_SCHEMA,
    TABLE_NAME,
    ORDINAL_POSITION;
