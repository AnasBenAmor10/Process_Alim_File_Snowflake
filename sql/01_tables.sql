-- =====================================================================
-- 01 - Objets du mécanisme de chargement de fichiers (schéma ED_UPLOADS de BD_LEGACY_SDD_C3)
--
--   META_CHARGEMENT_FICHIER    : paramétrage, une ligne = une règle (famille de fichiers -> table)
--                                3 colonnes obligatoires, le reste a une valeur par défaut
--   LOG_CHARGEMENT_FICHIER     : une ligne par fichier reçu (lignes du fichier vs lignes chargées)
--   LOG_CHARGEMENT_ERREUR      : une ligne par anomalie (ERREUR, AVERTISSEMENT), rien d'autre
--   V_CHARGEMENT_EXECUTION     : vue, une ligne par appel, calculée depuis LOG_CHARGEMENT_FICHIER
--   FN_CHGT_NORMALISER_NOM, FN_CHGT_LITTERAL, FN_CHGT_TYPE_SQL, FN_CHGT_MAINTENANT : fonctions utilitaires
--
-- Version précédente déjà déployée dans BSPOC : exécuter d'abord sql/00_reprise_depuis_bspoc.sql,
-- qui recopie les règles et l'historique dans ED_UPLOADS sans rien supprimer dans BSPOC.
--
-- Script rejouable : CREATE ... IF NOT EXISTS pour les tables, OR REPLACE pour le reste.
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA ED_UPLOADS;

-- ---------------------------------------------------------------------
-- 1. Paramétrage
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS META_CHARGEMENT_FICHIER (
    ID_REGLE         NUMBER(38,0) AUTOINCREMENT START 1 INCREMENT 1 ORDER,
    -- Obligatoire : quels fichiers, vers quelle table
    NOM_STAGE        VARCHAR(300)  NOT NULL,          -- BD.SCHEMA.STAGE (sans @)
    PATTERN_FICHIER  VARCHAR(500)  NOT NULL,          -- regex du chemin relatif au stage (correspondance complète)
    TABLE_CIBLE      VARCHAR(300)  NOT NULL,          -- TABLE, SCHEMA.TABLE ou BD.SCHEMA.TABLE
                                                      --   (BD par défaut : base courante, BD_LEGACY_SDD_C3 ; schéma par défaut : ED_UPLOADS)
    -- Facultatif : valeurs par défaut adaptées au cas courant
    SEPARATEUR       VARCHAR(5)    DEFAULT ';',       -- caractère, ou TAB
    LIGNE_ENTETE     NUMBER(5,0)   DEFAULT 1,         -- numéro de la ligne d'en-tête (3 = deux lignes de titre puis l'en-tête)
                                                      --   0 = pas d'en-tête : contrôle par position
    MODE_CHARGEMENT  VARCHAR(10)   DEFAULT 'OVERWRITE', -- OVERWRITE (INSERT OVERWRITE) | APPEND (INSERT)
    FEUILLE_XLSX     VARCHAR(200),                    -- XLSX : feuille à lire (NULL = première)
    OPTIONS          VARIANT,                         -- réglages rares, en JSON, voir la liste ci-dessous (NULL = aucun)
    ACTIF            BOOLEAN       DEFAULT TRUE,
    COMMENTAIRE      VARCHAR(1000),                   -- libellé libre de la règle
    DT_CREATION      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Clés acceptées dans OPTIONS (toutes facultatives ; une clé inconnue = erreur CONFIG_INVALIDE) :
--   encodage              'UTF8'     UTF8, ISO-8859-1, WINDOWS1252...
--   delimiteur_texte      '"'        caractère qui entoure les textes ; '' = aucun
--   valeurs_null          ''         valeurs lues comme NULL, séparées par | (ex : 'NULL|N/A') ; '' est toujours NULL
--   separateur_decimal    '.'        '.' ou ','
--   format_date           'AUTO'     ex : 'DD/MM/YYYY'
--   format_timestamp      'AUTO'     ex : 'DD/MM/YYYY HH24:MI:SS'
--   supprimer_espaces     true       espaces autour des valeurs
--   lignes_a_ignorer      0          fichier SANS en-tête (LIGNE_ENTETE = 0) : lignes de titre à sauter
--   accepter_fichier_vide false      false : fichier sans donnée = erreur (évite de vider la table)
--   seuil_lignes_rejetees 5          % maximum de lignes écartées (illisibles, mal formées, valeurs en défaut),
--                                    sur les lignes de données lues ; au-delà = fichier refusé
--   typage_creation       'VARCHAR'  table créée : 'VARCHAR' partout | 'INFERE' (types déduits des données)
--   format                'AUTO'     'AUTO' (selon l'extension) | 'CSV' | 'XLSX'
--
-- Règles fixes (demandes du tech lead, plus de paramètre) :
--   colonne manquante = erreur ; colonne en plus = chargée avec avertissement ;
--   ordre des colonnes changé = erreur ; table absente = créée à partir du fichier.

-- ---------------------------------------------------------------------
-- 2. Logs
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS LOG_CHARGEMENT_FICHIER (
    ID_EXECUTION               VARCHAR(36),
    ID_REGLE                   NUMBER(38,0),
    STAGE                      VARCHAR(300),
    NOM_FICHIER                VARCHAR(1000),
    FORMAT_FICHIER             VARCHAR(10),       -- CSV | XLSX
    FICHIER_CONVERTI           VARCHAR(1000),     -- XLSX : CSV produit (supprimé en fin d'appel)
    TABLE_CIBLE                VARCHAR(500),
    MODE_CHARGEMENT            VARCHAR(20),
    MODE_SIMULATION            BOOLEAN,           -- TRUE : appel en simulation (P_DRY_RUN), rien n'est écrit
    STATUT                     VARCHAR(30),       -- voir docs/MECANISME.md
    NB_COLONNES_FICHIER        NUMBER(38,0),
    NB_COLONNES_TABLE          NUMBER(38,0),      -- colonnes métier de la table (hors colonnes techniques)
    NB_LIGNES_FICHIER          NUMBER(38,0),      -- lignes de données présentes dans le fichier (hors lignes ignorées)
    NB_LIGNES_REJETEES         NUMBER(38,0),      -- lignes illisibles (guillemet non fermé, encodage...)
    NB_LIGNES_VIDES            NUMBER(38,0),      -- lignes sans aucune valeur, non chargées
    NB_LIGNES_TABLE_TEMPORAIRE NUMBER(38,0),      -- lignes du fichier chargées et contrôlées en table temporaire
    NB_LIGNES_TABLE_FINALE     NUMBER(38,0),      -- lignes du fichier écrites en table finale
    ECART_LIGNES               NUMBER(38,0),      -- NB_LIGNES_FICHIER - NB_LIGNES_TABLE_FINALE
    NB_ERREURS                 NUMBER(38,0),
    NB_AVERTISSEMENTS          NUMBER(38,0),
    TABLE_CREEE                BOOLEAN,
    MESSAGE                    VARCHAR,
    QUERY_ID_COPY              VARCHAR(100),
    QUERY_ID_INSERTION         VARCHAR(100),
    DT_DEBUT                   TIMESTAMP_NTZ,
    DT_FIN                     TIMESTAMP_NTZ,
    CHEMIN_RANGEMENT           VARCHAR(2000)      -- SP_CHARGER_NOUVEAUX_FICHIERS : chemin dans archives/, ou ECHEC DEPLACEMENT ...
);
-- Table créée avant l'ajout de MODE_SIMULATION (ou recopiée depuis BSPOC par sql/00) : colonne ajoutée
ALTER TABLE ED_UPLOADS.LOG_CHARGEMENT_FICHIER ADD COLUMN IF NOT EXISTS MODE_SIMULATION BOOLEAN;
-- Table créée avant SP_CHARGER_NOUVEAUX_FICHIERS (sql/08) : colonne ajoutée
ALTER TABLE ED_UPLOADS.LOG_CHARGEMENT_FICHIER ADD COLUMN IF NOT EXISTS CHEMIN_RANGEMENT VARCHAR(2000);

CREATE TABLE IF NOT EXISTS LOG_CHARGEMENT_ERREUR (
    ID_ANOMALIE                NUMBER(38,0) AUTOINCREMENT START 1 INCREMENT 1 ORDER,
    ID_EXECUTION               VARCHAR(36),
    ID_REGLE                   NUMBER(38,0),
    STAGE                      VARCHAR(300),
    NOM_FICHIER                VARCHAR(1000),
    TABLE_CIBLE                VARCHAR(500),
    NIVEAU                     VARCHAR(20),       -- ERREUR | AVERTISSEMENT
    CODE_ANOMALIE              VARCHAR(50),       -- COLONNE_MANQUANTE, COLONNE_EN_PLUS, TYPE_INCOMPATIBLE... (voir docs)
    COLONNE                    VARCHAR(2000),
    NB_LIGNES                  NUMBER(38,0),      -- nombre de lignes concernées
    NUMERO_LIGNE               NUMBER(38,0),      -- première ligne concernée (numéro dans le fichier)
    EXEMPLE_VALEUR             VARCHAR(1000),
    MESSAGE                    VARCHAR,
    DT_ANOMALIE                TIMESTAMP_NTZ
);

-- ---------------------------------------------------------------------
-- 2 bis. Vue de synthèse par appel (remplace l'ancienne table LOG_CHARGEMENT_EXECUTION)
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW V_CHARGEMENT_EXECUTION AS
SELECT ID_EXECUTION,
       MIN(DT_DEBUT)                                                  AS DT_DEBUT,
       MAX(DT_FIN)                                                    AS DT_FIN,
       DATEDIFF('second', MIN(DT_DEBUT), MAX(DT_FIN))                 AS DUREE_SECONDES,
       COUNT(*)                                                       AS NB_FICHIERS_RECUS,
       COUNT_IF(STATUT IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT'))    AS NB_FICHIERS_CHARGES,
       COUNT_IF(STATUT = 'DEJA_CHARGE')                               AS NB_FICHIERS_DEJA_CHARGES,
       COUNT_IF(STATUT = 'ERREUR')                                    AS NB_FICHIERS_EN_ERREUR,
       COUNT_IF(STATUT = 'ANNULE')                                    AS NB_FICHIERS_ANNULES,
       COUNT_IF(STATUT = 'NON_RECONNU')                               AS NB_FICHIERS_NON_RECONNUS,
       COUNT_IF(STATUT = 'AMBIGU')                                    AS NB_FICHIERS_AMBIGUS,
       COUNT_IF(STATUT = 'A_CHARGER')                                 AS NB_FICHIERS_A_CHARGER,
       COALESCE(SUM(NB_AVERTISSEMENTS), 0)                            AS NB_AVERTISSEMENTS,
       COALESCE(SUM(NB_LIGNES_TABLE_FINALE), 0)                       AS NB_LIGNES_CHARGEES,
       -- Simulation : colonne MODE_SIMULATION ; pour l'historique sans cette colonne, présence de fichiers A_CHARGER
       BOOLOR_AGG(COALESCE(MODE_SIMULATION, FALSE)) OR COUNT_IF(STATUT = 'A_CHARGER') > 0 AS MODE_SIMULATION,
       -- Mêmes règles que le statut rendu à Airflow par SP_CHARGER_FICHIERS
       CASE
           -- VALIDE : fichier contrôlé, pas encore écrit en table finale
           WHEN COUNT_IF(STATUT IN ('EN_COURS', 'VALIDE')) > 0                     THEN 'EN_COURS'
           WHEN (BOOLOR_AGG(COALESCE(MODE_SIMULATION, FALSE)) OR COUNT_IF(STATUT = 'A_CHARGER') > 0)
                AND COUNT_IF(STATUT IN ('ERREUR', 'NON_RECONNU', 'AMBIGU', 'ANNULE')) = 0 THEN 'SIMULATION_OK'
           WHEN BOOLOR_AGG(COALESCE(MODE_SIMULATION, FALSE)) OR COUNT_IF(STATUT = 'A_CHARGER') > 0 THEN 'SIMULATION_KO'
           WHEN COUNT_IF(STATUT IN ('ERREUR', 'NON_RECONNU', 'AMBIGU', 'ANNULE')) = 0
                AND COALESCE(SUM(NB_AVERTISSEMENTS), 0) > 0                         THEN 'SUCCES_AVEC_AVERTISSEMENTS'
           WHEN COUNT_IF(STATUT IN ('ERREUR', 'NON_RECONNU', 'AMBIGU', 'ANNULE')) = 0 THEN 'SUCCES'
           WHEN COUNT_IF(STATUT IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT')) = 0    THEN 'ECHEC'
           ELSE 'PARTIEL'
       END                                                            AS STATUT
  FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER
 GROUP BY ID_EXECUTION;

-- ---------------------------------------------------------------------
-- 3. Fonctions utilitaires
-- ---------------------------------------------------------------------
-- Nom de colonne normalisé : majuscules, sans accent, caractères spéciaux -> _, préfixe C_ s'il commence
-- par un chiffre. Appliqué des deux côtés (en-tête du fichier et colonnes de la table) pour les comparer.
CREATE OR REPLACE FUNCTION FN_CHGT_NORMALISER_NOM(P_NOM VARCHAR)
RETURNS VARCHAR
AS
$$
    IFF(
        REGEXP_LIKE(
            TRIM(REGEXP_REPLACE(UPPER(TRANSLATE(TRIM(REPLACE(P_NOM, CHR(65279), '')),
                     'àâäáãåçéèêëíìîïñóòôöõúùûüýÿÀÂÄÁÃÅÇÉÈÊËÍÌÎÏÑÓÒÔÖÕÚÙÛÜÝŸ',
                     'aaaaaaceeeeiiiinooooouuuuyyAAAAAACEEEEIIIINOOOOOUUUUYY')), '[^A-Z0-9]+', '_'), '_'),
            '[0-9].*'),
        'C_' || TRIM(REGEXP_REPLACE(UPPER(TRANSLATE(TRIM(REPLACE(P_NOM, CHR(65279), '')),
                     'àâäáãåçéèêëíìîïñóòôöõúùûüýÿÀÂÄÁÃÅÇÉÈÊËÍÌÎÏÑÓÒÔÖÕÚÙÛÜÝŸ',
                     'aaaaaaceeeeiiiinooooouuuuyyAAAAAACEEEEIIIINOOOOOUUUUYY')), '[^A-Z0-9]+', '_'), '_'),
        NULLIF(TRIM(REGEXP_REPLACE(UPPER(TRANSLATE(TRIM(REPLACE(P_NOM, CHR(65279), '')),
                     'àâäáãåçéèêëíìîïñóòôöõúùûüýÿÀÂÄÁÃÅÇÉÈÊËÍÌÎÏÑÓÒÔÖÕÚÙÛÜÝŸ',
                     'aaaaaaceeeeiiiinooooouuuuyyAAAAAACEEEEIIIINOOOOOUUUUYY')), '[^A-Z0-9]+', '_'), '_'), '')
    )
$$;

-- Texte -> littéral SQL sûr ('abc' ; les ' sont doublés, les \ échappés). NULL -> mot clé NULL.
CREATE OR REPLACE FUNCTION FN_CHGT_LITTERAL(P_TEXTE VARCHAR)
RETURNS VARCHAR
AS
$$
    IFF(P_TEXTE IS NULL, 'NULL',
        '''' || REPLACE(REPLACE(P_TEXTE, '\\', '\\\\'), '''', '''''') || '''')
$$;

-- Type SQL complet à partir des colonnes d'INFORMATION_SCHEMA.COLUMNS
CREATE OR REPLACE FUNCTION FN_CHGT_TYPE_SQL(
    P_DATA_TYPE VARCHAR, P_LONGUEUR NUMBER, P_PRECISION NUMBER, P_ECHELLE NUMBER, P_PRECISION_DATE NUMBER)
RETURNS VARCHAR
AS
$$
    CASE P_DATA_TYPE
        WHEN 'TEXT'          THEN 'VARCHAR(' || COALESCE(P_LONGUEUR, 16777216) || ')'
        WHEN 'BINARY'        THEN 'BINARY(' || COALESCE(P_LONGUEUR, 8388608) || ')'
        WHEN 'NUMBER'        THEN 'NUMBER(' || COALESCE(P_PRECISION, 38) || ',' || COALESCE(P_ECHELLE, 0) || ')'
        WHEN 'TIMESTAMP_NTZ' THEN 'TIMESTAMP_NTZ(' || COALESCE(P_PRECISION_DATE, 9) || ')'
        WHEN 'TIMESTAMP_LTZ' THEN 'TIMESTAMP_LTZ(' || COALESCE(P_PRECISION_DATE, 9) || ')'
        WHEN 'TIMESTAMP_TZ'  THEN 'TIMESTAMP_TZ(' || COALESCE(P_PRECISION_DATE, 9) || ')'
        WHEN 'TIME'          THEN 'TIME(' || COALESCE(P_PRECISION_DATE, 9) || ')'
        ELSE P_DATA_TYPE
    END
$$;

-- Heure de Paris sans fuseau, utilisée pour toutes les dates des logs
CREATE OR REPLACE FUNCTION FN_CHGT_MAINTENANT()
RETURNS TIMESTAMP_NTZ
AS
$$
    CONVERT_TIMEZONE('Europe/Paris', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ
$$;
