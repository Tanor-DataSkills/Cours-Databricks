/*======================================================================================================================================================================================================
--                                                                   M02 : CATALOG INVENTORY
--                                                                  Source : SYSTEM.INFORMATION_SCHEMA.CATALOGS

Objectif : Cette requête SQL interroge Unity Catalog pour extraire un inventaire des catalogues disponibles dans l'environnement Databricks. Elle correspond à 
une brique typique de gouvernance des données (ici identifiée comme M02 : CATALOG INVENTORY), utilisée pour auditer la structure des espaces de données, la propriété et la documentation.
  
Contrôles à effectuer : Catalog sans description / Catalog sans propriétaire clairement identifié / Catalogs techniques non documentés / Catalogs de production / Catalogs de développement ou de test
/ Catalogs contenant des données fournisseurs ou sensibles.
Ne déduisez pas le caractère production d'un catalog uniquement à partir de son nom. Faites valider son environnement par le responsable de plateforme.

Usage en gouvernance Databricks : Détecter les catalogues sans COMMENT (manque de documentation) / Repérer des CATALOG_OWNER nominatifs à migrer vers des groupes Unity Catalog / Suivre l'évolution du périmèt

ie: Dans cet exemple simulé, marketing_dev ressort immédiatement comme un point d'attention en gouvernance : le propriétaire est un compte individuel (alice.dupont@entreprise.fr) et le champ COMMENT est vide (NULL).
======================================================================================================================================================================================================

Sélection des métadonnées clés d'un catalogue*/

SELECT
    CATALOG_NAME,
    CATALOG_OWNER,
    COMMENT,
    CREATED,
    LAST_ALTERED
FROM system.information_schema.catalogs
WHERE CATALOG_NAME <> '__databricks_internal' --exclut le catalogue technique interne géré par Databricks afin de ne conserver que les catalogues pertinents pour l'inventaire et la gouvernance.
ORDER BY CATALOG_NAME;
