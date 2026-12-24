-- =====================================================================
-- 00 - Migration de la table de règles V2 (32 colonnes) vers la V3 (12 colonnes)
--
-- À lancer UNE fois, AVANT sql/01 à sql/04, et seulement si la V2 est déjà déployée
-- (table META_CHARGEMENT_FICHIER avec les colonnes AVEC_ENTETE, NB_LIGNES_A_IGNORER, SCHEMA_CIBLE...).
-- Installation neuve : ne pas lancer ce script.
--
--   1. l'ancienne table est renommée META_CHARGEMENT_FICHIER_V2 (gardée, consultable) ;
--   2. la nouvelle table est créée (même définition que sql/01) ;
--   3. les règles sont reprises avec les MÊMES ID_REGLE, pour garder le lien avec les logs ;
--      seuls les réglages différents de la valeur par défaut vont dans OPTIONS.
--
-- Réglages qui disparaissent (règles fixes, demandes du tech lead) :
--   CONTROLE_ORDRE_COLONNES (ordre changé = toujours erreur), ACCEPTER_COLONNES_EN_PLUS (colonne en plus =
--   toujours avertissement), CREER_TABLE_SI_ABSENTE (table absente = toujours créée).
--   La deuxième requête de l'étape 4 liste les règles V2 qui utilisaient une autre valeur.
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA BSPOC;

-- 1) Ancienne table mise de côté
ALTER TABLE BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER RENAME TO BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER_V2;

-- 2) Nouvelle table (même définition que sql/01_tables.sql). La numérotation automatique démarre après
--    le plus grand ID_REGLE de la V2, pour que les ID repris à l'étape 3 restent uniques.
EXECUTE IMMEDIATE $$
DECLARE
    v_debut NUMBER;
    v_sql   VARCHAR;
BEGIN
    SELECT COALESCE(MAX(ID_REGLE), 0) + 1 INTO :v_debut FROM BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER_V2;
    v_sql := 'CREATE TABLE IF NOT EXISTS BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER ('
          || 'ID_REGLE NUMBER(38,0) AUTOINCREMENT START ' || v_debut || ' INCREMENT 1 ORDER, '
          || 'NOM_STAGE VARCHAR(300) NOT NULL, '
          || 'PATTERN_FICHIER VARCHAR(500) NOT NULL, '
          || 'TABLE_CIBLE VARCHAR(300) NOT NULL, '
          || 'SEPARATEUR VARCHAR(5) DEFAULT '';'', '
          || 'LIGNE_ENTETE NUMBER(5,0) DEFAULT 1, '
          || 'MODE_CHARGEMENT VARCHAR(10) DEFAULT ''OVERWRITE'', '
          || 'FEUILLE_XLSX VARCHAR(200), '
          || 'OPTIONS VARIANT, '
          || 'ACTIF BOOLEAN DEFAULT TRUE, '
          || 'COMMENTAIRE VARCHAR(1000), '
          || 'DT_CREATION TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP())';
    EXECUTE IMMEDIATE :v_sql;
    RETURN 'Table creee, prochain ID_REGLE automatique : ' || v_debut;
END;
$$;

-- 3) Reprise des règles (ID_REGLE conservé)
INSERT INTO BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER
    (ID_REGLE, NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE, SEPARATEUR, LIGNE_ENTETE, MODE_CHARGEMENT, FEUILLE_XLSX,
     OPTIONS, ACTIF, COMMENTAIRE, DT_CREATION)
SELECT ID_REGLE, NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE, SEPARATEUR, LIGNE_ENTETE, MODE_CHARGEMENT, FEUILLE_XLSX,
       IFF(ARRAY_SIZE(OBJECT_KEYS(OPT)) = 0, NULL, OPT), ACTIF, COMMENTAIRE, DT_CREATION
  FROM (SELECT v.ID_REGLE,
               v.NOM_STAGE,
               v.PATTERN_FICHIER,
               -- BD par défaut omise : BSPOC.CLIENT plutôt que BD_LEGACY_SDD_C3.BSPOC.CLIENT
               IFF(UPPER(TRIM(COALESCE(v.BASE_CIBLE, 'BD_LEGACY_SDD_C3'))) = 'BD_LEGACY_SDD_C3', '',
                   UPPER(TRIM(v.BASE_CIBLE)) || '.') || UPPER(TRIM(v.SCHEMA_CIBLE)) || '.' || UPPER(TRIM(v.TABLE_CIBLE)) AS TABLE_CIBLE,
               COALESCE(NULLIF(v.SEPARATEUR, ''), ';')                                       AS SEPARATEUR,
               IFF(COALESCE(v.AVEC_ENTETE, TRUE), COALESCE(v.NB_LIGNES_A_IGNORER, 1), 0)     AS LIGNE_ENTETE,
               UPPER(COALESCE(v.MODE_CHARGEMENT, 'OVERWRITE'))                               AS MODE_CHARGEMENT,
               NULLIF(v.NOM_FEUILLE_XLSX, '')                                                AS FEUILLE_XLSX,
               -- OBJECT_CONSTRUCT ignore les paires dont la valeur est NULL : seuls les écarts au défaut restent
               OBJECT_CONSTRUCT(
                   'format',                NULLIF(UPPER(COALESCE(v.FORMAT_FICHIER, 'AUTO')), 'AUTO'),
                   'delimiteur_texte',      IFF(NULLIF(v.DELIMITEUR_TEXTE, '') IS NULL, '', NULLIF(v.DELIMITEUR_TEXTE, '"')),
                   'encodage',              NULLIF(UPPER(COALESCE(NULLIF(v.ENCODAGE, ''), 'UTF8')), 'UTF8'),
                   'valeurs_null',          NULLIF(v.VALEURS_NULL, ''),
                   'separateur_decimal',    NULLIF(COALESCE(NULLIF(v.SEPARATEUR_DECIMAL, ''), '.'), '.'),
                   'format_date',           NULLIF(UPPER(COALESCE(NULLIF(v.FORMAT_DATE, ''), 'AUTO')), 'AUTO'),
                   'format_timestamp',      NULLIF(UPPER(COALESCE(NULLIF(v.FORMAT_TIMESTAMP, ''), 'AUTO')), 'AUTO'),
                   'supprimer_espaces',     IFF(v.SUPPRIMER_ESPACES = FALSE, FALSE, NULL),
                   'lignes_a_ignorer',      IFF(v.AVEC_ENTETE = FALSE AND v.NB_LIGNES_A_IGNORER > 0, v.NB_LIGNES_A_IGNORER, NULL),
                   'accepter_fichier_vide', IFF(v.ACCEPTER_FICHIER_VIDE = TRUE, TRUE, NULL),
                   'seuil_lignes_rejetees', NULLIF(COALESCE(v.SEUIL_LIGNES_REJETEES, 0), 0),
                   'typage_creation',       NULLIF(UPPER(COALESCE(v.TYPAGE_CREATION, 'VARCHAR')), 'VARCHAR')
               )                                                                             AS OPT,
               COALESCE(v.ACTIF, TRUE)                                                       AS ACTIF,
               LEFT(NULLIF(TRIM(COALESCE(v.NOM_REGLE, '') || IFF(v.NOM_REGLE IS NOT NULL AND v.COMMENTAIRE IS NOT NULL, ' - ', '')
                                || COALESCE(v.COMMENTAIRE, '')), ''), 1000)                  AS COMMENTAIRE,
               v.DT_CREATION
          FROM BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER_V2 v);

-- 4) Contrôles
-- Règles reprises : comparer avec la V2
SELECT n.ID_REGLE, n.TABLE_CIBLE, n.LIGNE_ENTETE, n.SEPARATEUR, n.MODE_CHARGEMENT, n.OPTIONS,
       v.SCHEMA_CIBLE, v.TABLE_CIBLE AS TABLE_V2, v.AVEC_ENTETE, v.NB_LIGNES_A_IGNORER
  FROM BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER n
  JOIN BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER_V2 v ON v.ID_REGLE = n.ID_REGLE
 ORDER BY n.ID_REGLE;

-- Règles V2 qui utilisaient un réglage devenu fixe : comportement à vérifier
SELECT ID_REGLE, SCHEMA_CIBLE, TABLE_CIBLE,
       CONTROLE_ORDRE_COLONNES, ACCEPTER_COLONNES_EN_PLUS, CREER_TABLE_SI_ABSENTE
  FROM BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER_V2
 WHERE CONTROLE_ORDRE_COLONNES = FALSE OR ACCEPTER_COLONNES_EN_PLUS = FALSE OR CREER_TABLE_SI_ABSENTE = FALSE;

-- Quand tout est validé, l'ancienne table peut être supprimée :
-- DROP TABLE BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER_V2;

-- 5) LOG_CHARGEMENT_EXECUTION (V2) n'est plus alimentée : le bilan par appel est la vue V_CHARGEMENT_EXECUTION
--    (créée par sql/01). L'ancienne table reste consultable ; à supprimer à la main quand elle ne sert plus :
-- DROP TABLE BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_EXECUTION;
