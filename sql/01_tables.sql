-- =====================================================================
-- 01 - Tables et vue du mécanisme (BD_LEGACY_SDD_C3.BSPOC)
--   META_TABLE_FICHIER : paramétrage, une ligne = une règle (fichiers -> table)
--   LOG_RUN            : une ligne par appel de la procédure
--   LOG_FICHIER        : une ligne par fichier reçu en entrée
--   V_FICHIERS_CHARGES : fichiers déjà traités (pour qu'Airflow les exclue)
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA BSPOC;

-- ---------------------------------------------------------------------
-- Paramétrage
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS BD_LEGACY_SDD_C3.BSPOC.META_TABLE_FICHIER (
    NOM_TABLE                    VARCHAR(100),   -- table cible (sans schéma)
    PATTERN                      VARCHAR(200),   -- regex du chemin relatif au stage (correspondance complète)
    NOM_STAGE                    VARCHAR(200),   -- stage source, nom complet BD.SCHEMA.STAGE
    FREQUENCE                    VARCHAR(1),     -- non utilisée
    YESTERDAY                    VARCHAR(1),     -- non utilisée
    WAREHOUSE                    VARCHAR(200),   -- non utilisée (la procédure tourne sur le warehouse de l'appelant)
    MODE_CHARGEMENT              VARCHAR(100),   -- TRUNCATE (défaut, remplacement atomique par SWAP) | APPEND
    TYPE_FICHIER                 VARCHAR(100),   -- CSV
    SEPARATEUR                   VARCHAR(1),
    SKIP_HEADER                  NUMBER(38,0),
    FIELD_OPTIONALLY_ENCLOSED_BY VARCHAR(4),
    ROOT_TASK                    VARCHAR(100),   -- non utilisée
    PLANIFICATION                VARCHAR(50),    -- non utilisée
    NULL_IF                      BOOLEAN,
    IS_NEW                       BOOLEAN,        -- non utilisée
    SCHEMA_BD                    VARCHAR(100),   -- schéma de la table cible
    ACTIF                        BOOLEAN DEFAULT TRUE,
    ON_ERROR                     VARCHAR(20) DEFAULT 'ABORT_STATEMENT'  -- ABORT_STATEMENT | CONTINUE | SKIP_FILE
);

-- Si la table existait déjà sans ces deux colonnes :
ALTER TABLE BD_LEGACY_SDD_C3.BSPOC.META_TABLE_FICHIER ADD COLUMN IF NOT EXISTS ACTIF BOOLEAN DEFAULT TRUE;
ALTER TABLE BD_LEGACY_SDD_C3.BSPOC.META_TABLE_FICHIER ADD COLUMN IF NOT EXISTS ON_ERROR VARCHAR(20) DEFAULT 'ABORT_STATEMENT';

-- ---------------------------------------------------------------------
-- Logs
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS BD_LEGACY_SDD_C3.BSPOC.LOG_RUN (
    RUN_ID             VARCHAR,
    DT_DEBUT           TIMESTAMP_NTZ,
    DT_FIN             TIMESTAMP_NTZ,
    STAGE              VARCHAR,   -- stages des fichiers reçus (liste séparée par des virgules)
    DRY_RUN            BOOLEAN,
    NB_FICHIERS_RECUS  NUMBER,
    NB_CHARGES         NUMBER,   -- chargés (ou à charger en DRY_RUN)
    NB_DEJA_CHARGES    NUMBER,   -- ignorés car déjà chargés (mode APPEND)
    NB_ERREURS         NUMBER,   -- ERREUR + ANNULE
    NB_NON_RECONNUS    NUMBER,
    NB_AMBIGUS         NUMBER,
    TOTAL_LIGNES       NUMBER,
    STATUT             VARCHAR,  -- EN_COURS | OK | PARTIEL | KO | AUCUN_FICHIER | DRY_RUN
    MESSAGE            VARCHAR
);

CREATE TABLE IF NOT EXISTS BD_LEGACY_SDD_C3.BSPOC.LOG_FICHIER (
    RUN_ID           VARCHAR,
    STAGE            VARCHAR,
    NOM_FICHIER      VARCHAR,
    TABLE_CIBLE      VARCHAR,
    PATTERN          VARCHAR,
    STATUT           VARCHAR,  -- CHARGE | CHARGE_PARTIEL | DEJA_CHARGE | ERREUR | ANNULE | NON_RECONNU | AMBIGU | A_CHARGER
    LIGNES_PARSEES   NUMBER,
    LIGNES_CHARGEES  NUMBER,
    LIGNES_ERREUR    NUMBER,
    PREMIERE_ERREUR  VARCHAR,
    QUERY_ID         VARCHAR,
    MESSAGE          VARCHAR,
    DT_DEBUT         TIMESTAMP_NTZ,
    DT_FIN           TIMESTAMP_NTZ
);

-- ---------------------------------------------------------------------
-- Fichiers déjà traités : Airflow peut s'en servir pour ne pas les renvoyer
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW BD_LEGACY_SDD_C3.BSPOC.V_FICHIERS_CHARGES AS
SELECT STAGE, NOM_FICHIER, MAX(DT_FIN) AS DT_DERNIER_CHARGEMENT
FROM BD_LEGACY_SDD_C3.BSPOC.LOG_FICHIER
WHERE STATUT IN ('CHARGE', 'CHARGE_PARTIEL', 'DEJA_CHARGE')
GROUP BY STAGE, NOM_FICHIER;
