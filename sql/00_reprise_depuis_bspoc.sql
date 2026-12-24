-- =====================================================================
-- 00 - Reprise de l'ancien emplacement (BD_LEGACY_SDD_C3.BSPOC) vers BD_LEGACY_SDD_C3.ED_UPLOADS
--
-- À lancer UNE fois, AVANT sql/01 à sql/04, seulement si une version précédente du mécanisme
-- a déjà été déployée dans BSPOC. Installation neuve : ne pas lancer ce script.
--
--   1. crée META_CHARGEMENT_FICHIER dans ED_UPLOADS (numérotation après le plus grand ID_REGLE de BSPOC) ;
--   2. recopie les règles, avec les MÊMES ID_REGLE :
--        2a si la table de BSPOC est la V2 (32 colonnes : AVEC_ENTETE, SCHEMA_CIBLE...), conversion ;
--        2b si elle a déjà les 12 colonnes (LIGNE_ENTETE, OPTIONS...), copie telle quelle ;
--      la requête 0 dit laquelle des deux lancer ;
--   3. recopie l'historique des fichiers (LOG_CHARGEMENT_FICHIER) par CLONE, pour que la détection
--      DEJA_CHARGE (mode APPEND) continue de fonctionner.
--
-- RIEN n'est supprimé dans BSPOC : règles, logs (LOG_CHARGEMENT_FICHIER, LOG_CHARGEMENT_ERREUR,
-- LOG_CHARGEMENT_EXECUTION de la V2) et anciennes procédures restent consultables ; à supprimer à la main
-- quand ED_UPLOADS est validé (étape 5).
--
-- Tables cibles : les règles reprises gardent leur schéma écrit en clair (ex. BSPOC.CLIENT), donc les
-- données continuent d'aller au même endroit. Seule une TABLE_CIBLE SANS schéma va désormais dans ED_UPLOADS.
--
-- Réglages V2 qui disparaissent (règles fixes, demandes du tech lead) :
--   CONTROLE_ORDRE_COLONNES (ordre changé = toujours erreur), ACCEPTER_COLONNES_EN_PLUS (colonne en plus =
--   toujours avertissement), CREER_TABLE_SI_ABSENTE (table absente = toujours créée).
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA ED_UPLOADS;

-- 0) Quelle version est dans BSPOC ? 'V2' => étape 2a ; 'V3' => étape 2b
SELECT IFF(COUNT_IF(COLUMN_NAME = 'AVEC_ENTETE') > 0, 'V2', IFF(COUNT_IF(COLUMN_NAME = 'LIGNE_ENTETE') > 0, 'V3', 'ABSENTE'))
       AS VERSION_BSPOC
  FROM INFORMATION_SCHEMA.COLUMNS
 WHERE TABLE_SCHEMA = 'BSPOC' AND TABLE_NAME = 'META_CHARGEMENT_FICHIER';

-- 1) Table de règles dans ED_UPLOADS (même définition que sql/01_tables.sql). La numérotation automatique
--    démarre après le plus grand ID_REGLE de BSPOC, pour que les ID repris à l'étape 2 restent uniques.
EXECUTE IMMEDIATE $$
DECLARE
    v_debut NUMBER;
    v_sql   VARCHAR;
BEGIN
    SELECT COALESCE(MAX(ID_REGLE), 0) + 1 INTO :v_debut FROM BSPOC.META_CHARGEMENT_FICHIER;
    v_sql := 'CREATE TABLE IF NOT EXISTS META_CHARGEMENT_FICHIER ('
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

-- 2a) La table de BSPOC est la V2 (32 colonnes) : conversion vers les 12 colonnes
INSERT INTO ED_UPLOADS.META_CHARGEMENT_FICHIER
    (ID_REGLE, NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE, SEPARATEUR, LIGNE_ENTETE, MODE_CHARGEMENT, FEUILLE_XLSX,
     OPTIONS, ACTIF, COMMENTAIRE, DT_CREATION)
SELECT ID_REGLE, NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE, SEPARATEUR, LIGNE_ENTETE, MODE_CHARGEMENT, FEUILLE_XLSX,
       IFF(ARRAY_SIZE(OBJECT_KEYS(OPT)) = 0, NULL, OPT), ACTIF, COMMENTAIRE, DT_CREATION
  FROM (SELECT v.ID_REGLE,
               v.NOM_STAGE,
               v.PATTERN_FICHIER,
               -- Schéma toujours écrit (BSPOC.CLIENT) : une table sans schéma irait dans ED_UPLOADS ; BD par défaut omise
               IFF(UPPER(TRIM(COALESCE(v.BASE_CIBLE, CURRENT_DATABASE()))) = CURRENT_DATABASE(), '',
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
                   -- seuil V2 = nombre de lignes ; V3 = pourcentage (défaut 5 %) : non repris
                   'typage_creation',       NULLIF(UPPER(COALESCE(v.TYPAGE_CREATION, 'VARCHAR')), 'VARCHAR')
               )                                                                             AS OPT,
               COALESCE(v.ACTIF, TRUE)                                                       AS ACTIF,
               LEFT(NULLIF(TRIM(COALESCE(v.NOM_REGLE, '') || IFF(v.NOM_REGLE IS NOT NULL AND v.COMMENTAIRE IS NOT NULL, ' - ', '')
                                || COALESCE(v.COMMENTAIRE, '')), ''), 1000)                  AS COMMENTAIRE,
               v.DT_CREATION
          FROM BSPOC.META_CHARGEMENT_FICHIER v);

-- 2b) La table de BSPOC a déjà les 12 colonnes : copie telle quelle (enlever les -- pour lancer)
-- INSERT INTO ED_UPLOADS.META_CHARGEMENT_FICHIER
--     (ID_REGLE, NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE, SEPARATEUR, LIGNE_ENTETE, MODE_CHARGEMENT, FEUILLE_XLSX,
--      OPTIONS, ACTIF, COMMENTAIRE, DT_CREATION)
-- SELECT ID_REGLE, NOM_STAGE, PATTERN_FICHIER,
--        -- schéma écrit en clair : une table sans schéma irait dans ED_UPLOADS
--        IFF(ARRAY_SIZE(SPLIT(TABLE_CIBLE, '.')) = 1, 'BSPOC.' || TABLE_CIBLE, TABLE_CIBLE),
--        SEPARATEUR, LIGNE_ENTETE, MODE_CHARGEMENT, FEUILLE_XLSX, OPTIONS, ACTIF, COMMENTAIRE, DT_CREATION
--   FROM BSPOC.META_CHARGEMENT_FICHIER;

-- 3) Historique des fichiers : copie complète par CLONE (BSPOC n'est pas modifié).
--    MODE_SIMULATION est ajoutée par sql/01 ; elle reste vide pour l'historique.
CREATE TABLE IF NOT EXISTS LOG_CHARGEMENT_FICHIER
    CLONE BSPOC.LOG_CHARGEMENT_FICHIER;
--    L'historique des anomalies (LOG_CHARGEMENT_ERREUR) n'est pas recopié : il reste lisible dans BSPOC.

-- 4) Contrôles
-- Règles reprises : comparer avec BSPOC
SELECT n.ID_REGLE, n.TABLE_CIBLE, n.LIGNE_ENTETE, n.SEPARATEUR, n.MODE_CHARGEMENT, n.OPTIONS, n.ACTIF
  FROM ED_UPLOADS.META_CHARGEMENT_FICHIER n
 ORDER BY n.ID_REGLE;
SELECT COUNT(*) AS NB_REGLES_BSPOC FROM BSPOC.META_CHARGEMENT_FICHIER;
SELECT COUNT(*) AS NB_REGLES_ED_UPLOADS FROM ED_UPLOADS.META_CHARGEMENT_FICHIER;

-- V2 seulement : règles qui utilisaient un réglage devenu fixe, comportement à vérifier
-- SELECT ID_REGLE, SCHEMA_CIBLE, TABLE_CIBLE, CONTROLE_ORDRE_COLONNES, ACCEPTER_COLONNES_EN_PLUS, CREER_TABLE_SI_ABSENTE
--   FROM BSPOC.META_CHARGEMENT_FICHIER
--  WHERE CONTROLE_ORDRE_COLONNES = FALSE OR ACCEPTER_COLONNES_EN_PLUS = FALSE OR CREER_TABLE_SI_ABSENTE = FALSE;

-- Après déploiement de sql/01 à sql/04 dans ED_UPLOADS : mettre à jour l'appel Airflow
-- (ED_UPLOADS.SP_CHARGER_FICHIERS au lieu de BSPOC.SP_CHARGER_FICHIERS).

-- 5) Quand ED_UPLOADS est validé, l'ancien emplacement peut être nettoyé à la main (rien n'est lancé ici) :
-- DROP TABLE BSPOC.META_CHARGEMENT_FICHIER;
-- DROP TABLE BSPOC.LOG_CHARGEMENT_FICHIER;
-- DROP TABLE BSPOC.LOG_CHARGEMENT_ERREUR;
-- DROP TABLE IF EXISTS BSPOC.LOG_CHARGEMENT_EXECUTION;
-- DROP PROCEDURE IF EXISTS BSPOC.SP_CHARGER_FICHIERS(ARRAY, VARCHAR, BOOLEAN, BOOLEAN, BOOLEAN);
-- DROP PROCEDURE IF EXISTS BSPOC.SP_CHGT_PREPARER_FICHIER(VARCHAR, NUMBER, VARCHAR, VARCHAR, VARCHAR);
-- DROP PROCEDURE IF EXISTS BSPOC.SP_CHGT_CONVERTIR_XLSX_EN_CSV(VARCHAR, VARCHAR, VARCHAR);
