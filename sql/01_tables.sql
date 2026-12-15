-- =====================================================================
-- 01 - Tables du mécanisme (BD_LEGACY_SDD_C3.BSPOC)
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA BSPOC;

-- Paramétrage : une ligne = un flux fichier à charger
CREATE TABLE IF NOT EXISTS BD_LEGACY_SDD_C3.BSPOC.META_TABLE_FICHIER (
    NOM_TABLE                    VARCHAR(100),
    PATTERN                      VARCHAR(200),
    NOM_STAGE                    VARCHAR(200),
    FREQUENCE                    VARCHAR(1),
    YESTERDAY                    VARCHAR(1),
    WAREHOUSE                    VARCHAR(200),
    MODE_CHARGEMENT              VARCHAR(100),   -- APPEND | TRUNCATE (ou FULL)
    TYPE_FICHIER                 VARCHAR(100),
    SEPARATEUR                   VARCHAR(1),
    SKIP_HEADER                  NUMBER(38,0),
    FIELD_OPTIONALLY_ENCLOSED_BY VARCHAR(4),
    ROOT_TASK                    VARCHAR(100),
    PLANIFICATION                VARCHAR(50),
    NULL_IF                      BOOLEAN,
    IS_NEW                       BOOLEAN,
    SCHEMA_BD                    VARCHAR(100)
);

-- Journal des exécutions de la procédure
CREATE TABLE IF NOT EXISTS BD_LEGACY_SDD_C3.BSPOC.META_GEN_LOG (
    RUN_ID    VARCHAR,
    DT_RUN    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    NOM_TABLE VARCHAR,
    TASK_FQN  VARCHAR,
    ROOT_FQN  VARCHAR,
    STATUT    VARCHAR,   -- DRY_RUN / CREATED / RESUMED / ERROR
    MESSAGE   VARCHAR,
    SCRIPT    VARCHAR
);

-- Optionnel : reprendre les paramètres déjà saisis dans l'ancienne table
-- INSERT INTO BD_LEGACY_SDD_C3.BSPOC.META_TABLE_FICHIER
-- SELECT NOM_TABLE, PATTERN, NOM_STAGE, FREQUENCE, YESTERDAY, WAREHOUSE, MODE_CHARGEMENT, TYPE_FICHIER,
--        SEPARATEUR, SKIP_HEADER, FIELD_OPTIONALLY_ENCLOSED_BY, ROOT_TASK, PLANIFICATION, NULL_IF, IS_NEW, SCHEMA_BD
-- FROM GEN_C1_BD_DEFAULT.FABRIC_OME.META_TABLE_FICHIER;
