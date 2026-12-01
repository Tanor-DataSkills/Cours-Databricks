
/*===============================================================================================================================================================================================

                                                         -- M03 : SCHEMA INVENTORY

Objectif : Cette requête correspond à un contrôle d'inventaire des schémas (souvent noté M03 dans un référentiel de métriques/contrôles de gouvernance). 
Elle permet d'auditer la structure des bases/schémas exposés dans le catalogue, leur propriété (ownership), leur documentation et leur cycle de vie.
  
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
    CATALOG_NAME,
    SCHEMA_NAME,
    SCHEMA_OWNER,
    COMMENT,
    CREATED,
    LAST_ALTERED
FROM system.information_schema.schemata
WHERE CATALOG_NAME <> '__databricks_internal'
ORDER BY
    CATALOG_NAME,
    SCHEMA_NAME;
