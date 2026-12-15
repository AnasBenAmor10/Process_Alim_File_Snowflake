-- =====================================================================
-- 04 - Mise en place pas à pas (exemple)
-- WH_XXX, STG_XXX et MA_TABLE sont des exemples à remplacer.
-- =====================================================================

-- Étape 1 : créer la table de paramétrage, la vue et la procédure
--   exécuter sql/01_tables.sql, sql/02_vue_v_ome_tsk_copie.sql, sql/03_procedure_sp_gen_script_tasks.sql

-- Étape 2 : créer la task racine (une seule fois) : elle porte le planning
CREATE OR REPLACE TASK BD_LEGACY_SDD_C3.BSPOC.tsk_root_quotidien
    WAREHOUSE = WH_XXX
    SCHEDULE  = 'USING CRON 0 6 * * * Europe/Paris'
AS SELECT 1;

-- Étape 3 : déclarer le flux (1 ligne par flux), IS_NEW = TRUE
INSERT INTO BD_LEGACY_SDD_C3.BSPOC.META_TABLE_FICHIER
    (NOM_TABLE, PATTERN, NOM_STAGE, WAREHOUSE, MODE_CHARGEMENT, TYPE_FICHIER, SEPARATEUR,
     SKIP_HEADER, FIELD_OPTIONALLY_ENCLOSED_BY, ROOT_TASK, PLANIFICATION, NULL_IF, IS_NEW, SCHEMA_BD)
VALUES
    ('MA_TABLE', '.*ma_table_.*\\.csv', 'BD_LEGACY_SDD_C3.BSPOC.STG_XXX', 'WH_XXX', 'TRUNCATE', 'CSV', ';',
     1, '"', 'tsk_root_quotidien', NULL, TRUE, TRUE, 'BSPOC');

-- Étape 4 : générer le script (rien n'est créé), tous les flux ou un seul
CALL BD_LEGACY_SDD_C3.BSPOC.SP_GEN_SCRIPT_TASKS('BSPOC');
-- CALL BD_LEGACY_SDD_C3.BSPOC.SP_GEN_SCRIPT_TASKS('BSPOC', 'MA_TABLE');

-- Étape 5 : cliquer sur la cellule du résultat, copier, coller dans un worksheet, relire, exécuter.

-- Étape 6 (facultatif) : marquer le flux comme déployé pour qu'il ne ressorte plus
UPDATE BD_LEGACY_SDD_C3.BSPOC.META_TABLE_FICHIER SET IS_NEW = FALSE WHERE NOM_TABLE = 'MA_TABLE';

-- Étape 7 : tester sans attendre le cron (nom = tsk_copie_<NOM_TABLE>, suffixe _FULL en mode TRUNCATE)
EXECUTE TASK BD_LEGACY_SDD_C3.BSPOC.tsk_copie_MA_TABLE_FULL;

-- Étape 8 : vérifier le chargement
SELECT NAME, STATE, ERROR_MESSAGE, SCHEDULED_TIME, COMPLETED_TIME
FROM TABLE(BD_LEGACY_SDD_C3.INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'TSK_COPIE_MA_TABLE_FULL'))
ORDER BY SCHEDULED_TIME DESC;

SELECT FILE_NAME, STATUS, ROW_COUNT, FIRST_ERROR_MESSAGE
FROM TABLE(BD_LEGACY_SDD_C3.INFORMATION_SCHEMA.COPY_HISTORY(
        TABLE_NAME => 'BSPOC.MA_TABLE', START_TIME => DATEADD(hour, -24, CURRENT_TIMESTAMP())));

SELECT NOM_FICHIER, COUNT(*) AS NB_LIGNES
FROM BD_LEGACY_SDD_C3.BSPOC.MA_TABLE
GROUP BY NOM_FICHIER;

-- Modifier un flux : mettre à jour la ligne, remettre IS_NEW = TRUE, relancer l'étape 4 puis l'étape 5.
