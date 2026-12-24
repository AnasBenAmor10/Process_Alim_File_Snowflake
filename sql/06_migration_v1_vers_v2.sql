-- =====================================================================
-- 06 - Migration depuis la version 1 (META_TABLE_FICHIER, LOG_RUN, LOG_FICHIER)
--
-- À lancer une fois, après sql/01 à sql/04.
-- Les anciennes tables ne sont PAS supprimées : elles restent consultables.
-- L'ancienne procédure (4 paramètres) est supprimée par sql/04.
-- =====================================================================

-- 1) Reprise des règles
--    TRUNCATE / FULL -> OVERWRITE ; APPEND -> APPEND
--    SKIP_HEADER > 0 -> AVEC_ENTETE = TRUE : le contrôle se fait désormais PAR NOM DE COLONNE.
--      Vérifier que les noms de l'en-tête de chaque fichier correspondent aux colonnes de la table
--      (après normalisation : majuscules, sans accents, caractères spéciaux remplacés par _).
--      Sinon, passer la règle en AVEC_ENTETE = FALSE (contrôle par position, comme en V1).
--    CREER_TABLE_SI_ABSENTE = FALSE : en V1 la table devait exister, on garde ce comportement.
--    ON_ERROR n'existe plus : un fichier avec une ligne illisible est en erreur, sauf SEUIL_LIGNES_REJETEES.
--    NULL_IF = TRUE (V1 : '' lu comme NULL) : c'est le comportement par défaut en V2.
INSERT INTO BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER
    (NOM_REGLE, NOM_STAGE, PATTERN_FICHIER, FORMAT_FICHIER, SEPARATEUR, DELIMITEUR_TEXTE, AVEC_ENTETE,
     NB_LIGNES_A_IGNORER, SCHEMA_CIBLE, TABLE_CIBLE, MODE_CHARGEMENT, CREER_TABLE_SI_ABSENTE, ACTIF, COMMENTAIRE)
SELECT 'Repris de META_TABLE_FICHIER : ' || v.NOM_TABLE,
       UPPER(LTRIM(TRIM(v.NOM_STAGE), '@')),
       v."PATTERN",
       IFF(UPPER(v.TYPE_FICHIER) = 'XLSX', 'XLSX', 'AUTO'),
       COALESCE(NULLIF(v.SEPARATEUR, ''), ';'),
       NULLIF(v.FIELD_OPTIONALLY_ENCLOSED_BY, ''),
       COALESCE(v.SKIP_HEADER, 0) > 0,
       COALESCE(v.SKIP_HEADER, 0),
       UPPER(v.SCHEMA_BD),
       UPPER(v.NOM_TABLE),
       IFF(UPPER(v.MODE_CHARGEMENT) = 'APPEND', 'APPEND', 'OVERWRITE'),
       FALSE,
       COALESCE(v.ACTIF, TRUE),
       'Migration V1 du ' || TO_VARCHAR(CURRENT_DATE()) || ' : verifier AVEC_ENTETE (noms d''en-tete = noms de colonnes)'
  FROM BD_LEGACY_SDD_C3.BSPOC.META_TABLE_FICHIER v
 WHERE NOT EXISTS (SELECT 1
                     FROM BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER n
                    WHERE n.NOM_STAGE = UPPER(LTRIM(TRIM(v.NOM_STAGE), '@'))
                      AND n.PATTERN_FICHIER = v."PATTERN");

-- 2) Contrôle : règles reprises
SELECT ID_REGLE, NOM_REGLE, NOM_STAGE, PATTERN_FICHIER, AVEC_ENTETE, NB_LIGNES_A_IGNORER, SCHEMA_CIBLE, TABLE_CIBLE,
       MODE_CHARGEMENT, ACTIF
  FROM BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER
 ORDER BY ID_REGLE;

-- 3) Avant la mise en service : simulation sur des fichiers réels déjà présents sur les stages
-- CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@<STAGE>/<fichier>'), NULL, TRUE, FALSE);

-- 4) Historique : les fichiers déjà chargés en V1 (mode APPEND) ne sont pas connus de la V2.
--    Pour éviter qu'ils soient rechargés, reprendre ceux encore présents sur les stages :
INSERT INTO BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER
    (ID_EXECUTION, STAGE, NOM_FICHIER, TABLE_CIBLE, MODE_CHARGEMENT, STATUT, MESSAGE, DT_DEBUT, DT_FIN)
SELECT 'MIGRATION_V1', f.STAGE, f.NOM_FICHIER, UPPER(f.TABLE_CIBLE), 'APPEND', 'CHARGE',
       'Repris de LOG_FICHIER (V1, RUN_ID ' || f.RUN_ID || ')', f.DT_DEBUT, f.DT_FIN
  FROM BD_LEGACY_SDD_C3.BSPOC.LOG_FICHIER f
 WHERE f.STATUT IN ('CHARGE', 'CHARGE_PARTIEL')
   AND f.TABLE_CIBLE IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY f.STAGE, f.NOM_FICHIER, f.TABLE_CIBLE ORDER BY f.DT_DEBUT DESC) = 1;
