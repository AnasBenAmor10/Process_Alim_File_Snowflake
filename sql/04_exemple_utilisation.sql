-- =====================================================================
-- 04 - Exemple d'utilisation
-- WH_XXX, STG_XXX et MA_TABLE sont des exemples à remplacer.
-- =====================================================================

-- 1) Task racine (une seule fois) : porte le planning
CREATE OR REPLACE TASK BD_LEGACY_SDD_C3.BSPOC.tsk_root_quotidien
    WAREHOUSE = WH_XXX
    SCHEDULE  = 'USING CRON 0 6 * * * Europe/Paris'
AS SELECT 1;

-- 2) Déclarer un flux (1 ligne par flux)
INSERT INTO BD_LEGACY_SDD_C3.BSPOC.META_TABLE_FICHIER
    (NOM_TABLE, PATTERN, NOM_STAGE, WAREHOUSE, MODE_CHARGEMENT, TYPE_FICHIER, SEPARATEUR,
     SKIP_HEADER, FIELD_OPTIONALLY_ENCLOSED_BY, ROOT_TASK, PLANIFICATION, NULL_IF, IS_NEW, SCHEMA_BD)
VALUES
    ('MA_TABLE', '.*ma_table_.*\\.csv', 'BD_LEGACY_SDD_C3.BSPOC.STG_XXX', 'WH_XXX', 'TRUNCATE', 'CSV', ';',
     1, '"', 'tsk_root_quotidien', NULL, TRUE, TRUE, 'BSPOC');

-- 3) Vérifier sans rien créer (DRY_RUN), puis relire les scripts générés
CALL BD_LEGACY_SDD_C3.BSPOC.SP_GEN_TASKS_COPIE('BSPOC', NULL, TRUE);

SELECT NOM_TABLE, STATUT, MESSAGE, SCRIPT
FROM BD_LEGACY_SDD_C3.BSPOC.META_GEN_LOG
WHERE RUN_ID = '<RUN_ID retourné par la procédure>';

-- 4) Créer et activer les tasks
CALL BD_LEGACY_SDD_C3.BSPOC.SP_GEN_TASKS_COPIE('BSPOC', NULL, FALSE);

-- Un seul flux
-- CALL BD_LEGACY_SDD_C3.BSPOC.SP_GEN_TASKS_COPIE('BSPOC', 'MA_TABLE', FALSE);

-- Modifier un flux : mettre à jour la ligne, remettre IS_NEW = TRUE, relancer la procédure
-- UPDATE BD_LEGACY_SDD_C3.BSPOC.META_TABLE_FICHIER SET IS_NEW = TRUE WHERE NOM_TABLE = 'MA_TABLE';

-- Contrôle après un appel
SELECT NOM_TABLE, TASK_FQN, STATUT, MESSAGE
FROM BD_LEGACY_SDD_C3.BSPOC.META_GEN_LOG
WHERE RUN_ID = '<RUN_ID>'
ORDER BY DT_RUN;
