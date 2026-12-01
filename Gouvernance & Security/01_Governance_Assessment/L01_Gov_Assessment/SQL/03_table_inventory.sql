
/*=============================================================================================================================================================================================================================
                                                                 M04 : TABLE AND VIEW INVENTORY

Objectif : Cette requête est un classique pour construire un inventaire exhaustif des objets tabulaires (tables et vues) accessibles à l'utilisateur ou au service principal exécutant la requête à travers les catalogues.
  
Contrôles à effectuer : 
Catalog sans description / Catalog sans propriétaire clairement identifié / Catalogs techniques non documentés / Catalogs de production / Catalogs de développement ou de test
/ Catalogs contenant des données fournisseurs ou sensibles.
Ne déduisez pas le caractère production d'un catalog uniquement à partir de son nom. Faites valider son environnement par le responsable de plateforme.

Usage en gouvernance Databricks : 

ie: v_monthly_revenue et tmp_churn_test sans COMMENT : deux candidats typiques pour une règle de conformité demandant une description métier obligatoire en zone gold ou un nettoyage des objets de test anciens en sandbox.

Écart CREATED vs LAST_ALTERED sur tmp_churn_test : l'objet n'a plus été modifié depuis juin 2025, ce qui signale un probable artefact d'expérimentation à archiver ou supprimer.
======================================================================================================================================================================================================*/


SELECT
    TABLE_CATALOG,
    TABLE_SCHEMA,
    TABLE_NAME,
    TABLE_TYPE,
    IS_INSERTABLE_INTO,
    COMMIT_ACTION,
    CREATED,
    LAST_ALTERED,
    LAST_ALTERED_BY,
    COMMENT
FROM system.information_schema.tables
WHERE TABLE_CATALOG <> '__databricks_internal'
ORDER BY
    TABLE_CATALOG,
    TABLE_SCHEMA,
    TABLE_NAME;
