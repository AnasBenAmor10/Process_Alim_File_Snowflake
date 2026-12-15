-- =====================================================================
-- 01 - Table de paramétrage (BD_LEGACY_SDD_C3.BSPOC)
-- Une ligne = un flux fichier (stage) à charger dans une table existante.
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA BSPOC;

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

-- =====================================================================
-- Exemple : charger un fichier dans une table (noms à remplacer)
-- Fichier clients_20261215.csv (séparateur ;, 1 ligne d'en-tête) -> table CLIENT
-- =====================================================================
-- a) Table cible (colonnes dans l'ordre du fichier, puis NOM_FICHIER et DT_INSERT)
-- CREATE TABLE IF NOT EXISTS BD_LEGACY_SDD_C3.BSPOC.CLIENT (
--     ID_CLIENT   NUMBER(18,0),
--     NOM         VARCHAR(200),
--     DT_CREATION DATE,
--     NOM_FICHIER VARCHAR,
--     DT_INSERT   TIMESTAMP_NTZ
-- );
--
-- b) Stage où l'on dépose les fichiers
-- CREATE STAGE IF NOT EXISTS BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT;
--
-- c) Déposer le fichier dans le stage (depuis SnowSQL ou Snowflake CLI)
-- PUT file:///chemin/clients_20261215.csv @BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT AUTO_COMPRESS=FALSE;
-- LIST @BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT;
--
-- d) Déclarer le flux (1 ligne dans META_TABLE_FICHIER)
-- INSERT INTO BD_LEGACY_SDD_C3.BSPOC.META_TABLE_FICHIER
--     (NOM_TABLE, PATTERN, NOM_STAGE, WAREHOUSE, MODE_CHARGEMENT, TYPE_FICHIER, SEPARATEUR,
--      SKIP_HEADER, FIELD_OPTIONALLY_ENCLOSED_BY, ROOT_TASK, PLANIFICATION, NULL_IF, IS_NEW, SCHEMA_BD)
-- VALUES
--     ('CLIENT', '.*clients_.*\\.csv', 'BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT', 'WH_XXX', 'APPEND', 'CSV', ';',
--      1, '"', NULL, '0 6 * * * Europe/Paris', TRUE, TRUE, 'BSPOC');
--
-- e) Générer le script, le copier, l'exécuter, puis vérifier (voir 04_exemple_utilisation.sql)
-- CALL BD_LEGACY_SDD_C3.BSPOC.SP_GEN_SCRIPT_TASKS('BSPOC', 'CLIENT');
