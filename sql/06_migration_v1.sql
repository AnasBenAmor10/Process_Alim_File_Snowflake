-- =====================================================================
-- 06 - Migration depuis la version 1 (META_TABLE_FICHIER, LOG_RUN, LOG_FICHIER) vers la version actuelle
--
-- À lancer une fois, après sql/01 à sql/04. Les tables V1 sont lues dans BSPOC, les règles et l'historique
-- sont écrits dans ED_UPLOADS. Les tables cibles gardent leur schéma V1 (SCHEMA_BD), écrit en clair dans TABLE_CIBLE.
-- Les anciennes tables ne sont PAS supprimées : elles restent consultables.
-- L'ancienne procédure (4 paramètres) est supprimée par sql/04.
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA ED_UPLOADS;

-- 1) Reprise des règles
--    TRUNCATE / FULL -> OVERWRITE ; APPEND -> APPEND
--    SKIP_HEADER = n > 0 -> LIGNE_ENTETE = n : le contrôle se fait désormais PAR NOM DE COLONNE.
--      Vérifier que les noms de l'en-tête de chaque fichier correspondent aux colonnes de la table
--      (après normalisation : majuscules, sans accents, caractères spéciaux remplacés par _).
--      Sinon, passer la règle en LIGNE_ENTETE = 0 avec OPTIONS {"lignes_a_ignorer": n}
--      (contrôle par position, comme en V1).
--    ON_ERROR n'existe plus : une ligne illisible ou en défaut est écartée (avertissement), le reste est chargé ;
--    au-delà de options.seuil_lignes_rejetees (% des lignes de données, 5 par défaut), le fichier est refusé.
--    NULL_IF = TRUE (V1 : '' lu comme NULL) : c'est le comportement par défaut.
--    Table absente : elle est désormais créée à partir du fichier (en V1 elle devait exister).
INSERT INTO ED_UPLOADS.META_CHARGEMENT_FICHIER
    (NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE, SEPARATEUR, LIGNE_ENTETE, MODE_CHARGEMENT, OPTIONS, ACTIF, COMMENTAIRE)
SELECT UPPER(LTRIM(TRIM(v.NOM_STAGE), '@')),
       v."PATTERN",
       UPPER(v.SCHEMA_BD) || '.' || UPPER(v.NOM_TABLE),
       COALESCE(NULLIF(v.SEPARATEUR, ''), ';'),
       COALESCE(v.SKIP_HEADER, 0),
       IFF(UPPER(v.MODE_CHARGEMENT) = 'APPEND', 'APPEND', 'OVERWRITE'),
       OBJECT_CONSTRUCT(   -- valeurs NULL ignorées : {} si aucun écart au défaut
           'format',           IFF(UPPER(v.TYPE_FICHIER) = 'XLSX', 'XLSX', NULL),
           'delimiteur_texte', IFF(NULLIF(v.FIELD_OPTIONALLY_ENCLOSED_BY, '') IS NULL, '',
                                   NULLIF(REPLACE(v.FIELD_OPTIONALLY_ENCLOSED_BY, '''', ''), '"'))
       ),
       COALESCE(v.ACTIF, TRUE),
       'Repris de META_TABLE_FICHIER (V1) le ' || TO_VARCHAR(CURRENT_DATE()) || ' : verifier que l''en-tete = noms de colonnes'
  FROM BSPOC.META_TABLE_FICHIER v
 WHERE NOT EXISTS (SELECT 1
                     FROM ED_UPLOADS.META_CHARGEMENT_FICHIER n
                    WHERE n.NOM_STAGE = UPPER(LTRIM(TRIM(v.NOM_STAGE), '@'))
                      AND n.PATTERN_FICHIER = v."PATTERN");

-- 2) Contrôle : règles reprises
SELECT ID_REGLE, NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE, LIGNE_ENTETE, SEPARATEUR, MODE_CHARGEMENT, OPTIONS, ACTIF
  FROM ED_UPLOADS.META_CHARGEMENT_FICHIER
 ORDER BY ID_REGLE;

-- 3) Avant la mise en service : simulation sur des fichiers réels déjà présents sur les stages
-- CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@<STAGE>/<fichier>'), NULL, TRUE, FALSE);

-- 4) Historique : les fichiers déjà chargés en V1 (mode APPEND) ne sont pas connus de la V2.
--    Pour éviter qu'ils soient rechargés, reprendre ceux encore présents sur les stages :
INSERT INTO ED_UPLOADS.LOG_CHARGEMENT_FICHIER
    (ID_EXECUTION, STAGE, NOM_FICHIER, TABLE_CIBLE, MODE_CHARGEMENT, STATUT, MESSAGE, DT_DEBUT, DT_FIN)
SELECT 'MIGRATION_V1', f.STAGE, f.NOM_FICHIER, UPPER(f.TABLE_CIBLE), 'APPEND', 'CHARGE',
       'Repris de LOG_FICHIER (V1, RUN_ID ' || f.RUN_ID || ')', f.DT_DEBUT, f.DT_FIN
  FROM BSPOC.LOG_FICHIER f
 WHERE f.STATUT IN ('CHARGE', 'CHARGE_PARTIEL')
   AND f.TABLE_CIBLE IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY f.STAGE, f.NOM_FICHIER, f.TABLE_CIBLE ORDER BY f.DT_DEBUT DESC) = 1;
