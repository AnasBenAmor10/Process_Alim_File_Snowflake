-- =====================================================================
-- 01 - Objets du mécanisme de chargement de fichiers (BD_LEGACY_SDD_C3.BSPOC)
--
--   META_CHARGEMENT_FICHIER    : paramétrage, une ligne = une règle (famille de fichiers -> table)
--   LOG_CHARGEMENT_EXECUTION   : une ligne par appel de SP_CHARGER_FICHIERS
--   LOG_CHARGEMENT_FICHIER     : une ligne par fichier reçu (lignes du fichier vs lignes chargées)
--   LOG_CHARGEMENT_ERREUR      : une ligne par anomalie (ERREUR, AVERTISSEMENT, INFO)
--   STG_CHARGEMENT_CONVERSION  : stage interne des CSV issus des fichiers XLSX
--   V_CHARGEMENT_FICHIERS_CHARGES, V_CHARGEMENT_DERNIER_STATUT : vues de suivi
--   FN_CHGT_NORMALISER_NOM, FN_CHGT_LITTERAL, FN_CHGT_TYPE_SQL : fonctions utilitaires
--
-- Script rejouable : CREATE ... IF NOT EXISTS pour les tables et le stage, OR REPLACE pour le reste.
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA BSPOC;

-- ---------------------------------------------------------------------
-- 1. Paramétrage
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER (
    ID_REGLE                   NUMBER(38,0) AUTOINCREMENT START 1 INCREMENT 1 ORDER,
    NOM_REGLE                  VARCHAR(200),                              -- libellé lisible
    -- Quels fichiers
    NOM_STAGE                  VARCHAR(300)  NOT NULL,                    -- BD.SCHEMA.STAGE (sans @)
    PATTERN_FICHIER            VARCHAR(500)  NOT NULL,                    -- regex du chemin relatif au stage (correspondance complète)
    FORMAT_FICHIER             VARCHAR(10)   DEFAULT 'AUTO',              -- AUTO (par extension) | CSV | XLSX
    -- Lecture du fichier
    SEPARATEUR                 VARCHAR(5)    DEFAULT ';',                 -- caractère, ou TAB
    DELIMITEUR_TEXTE           VARCHAR(1)    DEFAULT '"',                 -- NULL ou '' : aucun
    ENCODAGE                   VARCHAR(30)   DEFAULT 'UTF8',              -- UTF8, ISO-8859-1, WINDOWS1252...
    AVEC_ENTETE                BOOLEAN       DEFAULT TRUE,                -- TRUE : contrôle par nom de colonne ; FALSE : par position
    NB_LIGNES_A_IGNORER        NUMBER(5,0)   DEFAULT 1,                   -- lignes avant les données ; si AVEC_ENTETE, l'en-tête est la dernière
    NOM_FEUILLE_XLSX           VARCHAR(200),                              -- XLSX : feuille à lire (NULL = première)
    SUPPRIMER_ESPACES          BOOLEAN       DEFAULT TRUE,                -- espaces autour des valeurs
    VALEURS_NULL               VARCHAR(500)  DEFAULT '',                  -- valeurs lues comme NULL, séparées par | (ex : NULL|N/A). '' est toujours NULL
    SEPARATEUR_DECIMAL         VARCHAR(1)    DEFAULT '.',                 -- '.' ou ','
    FORMAT_DATE                VARCHAR(50)   DEFAULT 'AUTO',              -- ex : DD/MM/YYYY
    FORMAT_TIMESTAMP           VARCHAR(50)   DEFAULT 'AUTO',              -- ex : DD/MM/YYYY HH24:MI:SS
    -- Où charger
    BASE_CIBLE                 VARCHAR(100)  DEFAULT 'BD_LEGACY_SDD_C3',
    SCHEMA_CIBLE               VARCHAR(100)  NOT NULL,
    TABLE_CIBLE                VARCHAR(200)  NOT NULL,
    MODE_CHARGEMENT            VARCHAR(20)   DEFAULT 'OVERWRITE',         -- OVERWRITE (INSERT OVERWRITE) | APPEND (INSERT)
    -- Règles de contrôle
    CREER_TABLE_SI_ABSENTE     BOOLEAN       DEFAULT TRUE,
    TYPAGE_CREATION            VARCHAR(10)   DEFAULT 'VARCHAR',           -- table créée : VARCHAR partout | INFERE (types déduits des données)
    CONTROLE_ORDRE_COLONNES    BOOLEAN       DEFAULT TRUE,                -- TRUE : ordre différent de la table = erreur
    ACCEPTER_COLONNES_EN_PLUS  BOOLEAN       DEFAULT TRUE,                -- TRUE : colonne en plus = avertissement (ignorée) ; FALSE = erreur
    ACCEPTER_FICHIER_VIDE      BOOLEAN       DEFAULT FALSE,               -- FALSE : fichier sans donnée = erreur (évite de vider la table)
    SEUIL_LIGNES_REJETEES      NUMBER(38,0)  DEFAULT 0,                   -- lignes illisibles tolérées (avertissement) ; au-delà = erreur
    ACTIF                      BOOLEAN       DEFAULT TRUE,
    COMMENTAIRE                VARCHAR(1000),
    DT_CREATION                TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    DT_MAJ                     TIMESTAMP_NTZ
);

-- ---------------------------------------------------------------------
-- 2. Logs
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_EXECUTION (
    ID_EXECUTION               VARCHAR(36),
    DT_DEBUT                   TIMESTAMP_NTZ,
    DT_FIN                     TIMESTAMP_NTZ,
    DUREE_SECONDES             NUMBER(38,0),
    UTILISATEUR                VARCHAR(200),
    ROLE_EXECUTION             VARCHAR(200),
    ENTREPOT                   VARCHAR(200),
    MODE_SIMULATION            BOOLEAN,
    FORCER                     BOOLEAN,
    NB_FICHIERS_RECUS          NUMBER(38,0),
    NB_FICHIERS_CHARGES        NUMBER(38,0),      -- CHARGE + CHARGE_AVEC_AVERTISSEMENT (A_CHARGER en simulation)
    NB_FICHIERS_DEJA_CHARGES   NUMBER(38,0),
    NB_FICHIERS_EN_ERREUR      NUMBER(38,0),
    NB_FICHIERS_ANNULES        NUMBER(38,0),
    NB_FICHIERS_NON_RECONNUS   NUMBER(38,0),
    NB_FICHIERS_AMBIGUS        NUMBER(38,0),
    NB_AVERTISSEMENTS          NUMBER(38,0),
    NB_LIGNES_CHARGEES         NUMBER(38,0),
    STATUT                     VARCHAR(30),       -- EN_COURS | SUCCES | SUCCES_AVEC_AVERTISSEMENTS | PARTIEL | ECHEC
                                                  -- | AUCUN_FICHIER | SIMULATION_OK | SIMULATION_KO
    MESSAGE                    VARCHAR,
    PARAMETRES                 VARIANT            -- liste reçue et paramètres d'appel
);

CREATE TABLE IF NOT EXISTS BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER (
    ID_EXECUTION               VARCHAR(36),
    ID_REGLE                   NUMBER(38,0),
    STAGE                      VARCHAR(300),
    NOM_FICHIER                VARCHAR(1000),
    FORMAT_FICHIER             VARCHAR(10),       -- CSV | XLSX
    FICHIER_CONVERTI           VARCHAR(1000),     -- XLSX : CSV produit (supprimé en fin d'appel)
    TABLE_CIBLE                VARCHAR(500),
    MODE_CHARGEMENT            VARCHAR(20),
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
    DT_FIN                     TIMESTAMP_NTZ
);

CREATE TABLE IF NOT EXISTS BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_ERREUR (
    ID_ANOMALIE                NUMBER(38,0) AUTOINCREMENT START 1 INCREMENT 1 ORDER,
    ID_EXECUTION               VARCHAR(36),
    ID_REGLE                   NUMBER(38,0),
    STAGE                      VARCHAR(300),
    NOM_FICHIER                VARCHAR(1000),
    TABLE_CIBLE                VARCHAR(500),
    NIVEAU                     VARCHAR(20),       -- ERREUR | AVERTISSEMENT | INFO
    CODE_ANOMALIE              VARCHAR(50),       -- COLONNE_MANQUANTE, COLONNE_EN_PLUS, TYPE_INCOMPATIBLE... (voir docs)
    COLONNE                    VARCHAR(2000),
    NB_LIGNES                  NUMBER(38,0),      -- nombre de lignes concernées
    NUMERO_LIGNE               NUMBER(38,0),      -- première ligne concernée (numéro dans le fichier)
    EXEMPLE_VALEUR             VARCHAR(1000),
    MESSAGE                    VARCHAR,
    DT_ANOMALIE                TIMESTAMP_NTZ
);

-- ---------------------------------------------------------------------
-- 3. Stage interne des fichiers XLSX convertis en CSV (dossier de l'appel supprimé en fin d'appel)
-- ---------------------------------------------------------------------
CREATE STAGE IF NOT EXISTS BD_LEGACY_SDD_C3.BSPOC.STG_CHARGEMENT_CONVERSION
    COMMENT = 'CSV temporaires issus des XLSX (SP_CHGT_CONVERTIR_XLSX_EN_CSV), un dossier par ID_EXECUTION';

-- ---------------------------------------------------------------------
-- 4. Fonctions utilitaires
-- ---------------------------------------------------------------------
-- Nom de colonne normalisé : majuscules, sans accent, caractères spéciaux -> _, préfixe C_ s'il commence
-- par un chiffre. Appliqué des deux côtés (en-tête du fichier et colonnes de la table) pour les comparer.
CREATE OR REPLACE FUNCTION BD_LEGACY_SDD_C3.BSPOC.FN_CHGT_NORMALISER_NOM(P_NOM VARCHAR)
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
CREATE OR REPLACE FUNCTION BD_LEGACY_SDD_C3.BSPOC.FN_CHGT_LITTERAL(P_TEXTE VARCHAR)
RETURNS VARCHAR
AS
$$
    IFF(P_TEXTE IS NULL, 'NULL',
        '''' || REPLACE(REPLACE(P_TEXTE, '\\', '\\\\'), '''', '''''') || '''')
$$;

-- Type SQL complet à partir des colonnes d'INFORMATION_SCHEMA.COLUMNS
CREATE OR REPLACE FUNCTION BD_LEGACY_SDD_C3.BSPOC.FN_CHGT_TYPE_SQL(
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

-- ---------------------------------------------------------------------
-- 5. Vues de suivi
-- ---------------------------------------------------------------------
-- Fichiers déjà chargés : Airflow peut s'en servir pour ne pas les renvoyer
CREATE OR REPLACE VIEW BD_LEGACY_SDD_C3.BSPOC.V_CHARGEMENT_FICHIERS_CHARGES AS
SELECT STAGE, NOM_FICHIER, TABLE_CIBLE, MAX(DT_FIN) AS DT_DERNIER_CHARGEMENT
FROM BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER
WHERE STATUT IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT')
GROUP BY STAGE, NOM_FICHIER, TABLE_CIBLE;

-- Dernier passage de chaque fichier, avec ses compteurs (suivi quotidien)
CREATE OR REPLACE VIEW BD_LEGACY_SDD_C3.BSPOC.V_CHARGEMENT_DERNIER_STATUT AS
SELECT *
FROM BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER
QUALIFY ROW_NUMBER() OVER (PARTITION BY STAGE, NOM_FICHIER ORDER BY DT_DEBUT DESC) = 1;
