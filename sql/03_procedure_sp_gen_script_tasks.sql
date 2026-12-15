-- =====================================================================
-- 05 - Procédure qui RETOURNE le script des tasks (rien n'est créé)
-- Le résultat est un texte à copier-coller dans un worksheet puis à exécuter.
-- Il contient : suspension des parents, CREATE TASK de chaque flux, activation.
-- Aucune écriture : ni tasks, ni journal, ni changement de IS_NEW.
-- =====================================================================
CREATE OR REPLACE PROCEDURE BD_LEGACY_SDD_C3.BSPOC.SP_GEN_SCRIPT_TASKS(
    P_SCHEMA_BD VARCHAR,
    P_NOM_TABLE VARCHAR DEFAULT NULL   -- NULL = tous les flux IS_NEW du schéma
)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
DECLARE
    v_script VARCHAR;
BEGIN
    WITH S AS (
        SELECT *
        FROM BD_LEGACY_SDD_C3.BSPOC.V_OME_TSK_COPIE
        WHERE UPPER(SCHEMA_BD) = UPPER(:P_SCHEMA_BD)
          AND (:P_NOM_TABLE IS NULL OR UPPER(NOM_TABLE) = UPPER(:P_NOM_TABLE))
    )
    SELECT
        '-- 1) Suspendre les tasks parentes' || CHR(10)
        || COALESCE((SELECT LISTAGG(DISTINCT 'ALTER TASK IF EXISTS ' || ROOT_FQN || ' SUSPEND;', CHR(10))
                     FROM S WHERE ROOT_FQN IS NOT NULL), '-- (aucune)')
        || CHR(10) || CHR(10)
        || '-- 2) Créer les tasks' || CHR(10)
        || (SELECT LISTAGG('-- ' || NOM_TABLE || CHR(10) || SCRIPT_OME, CHR(10) || CHR(10))
                   WITHIN GROUP (ORDER BY NOM_TABLE)
            FROM S)
        || CHR(10) || CHR(10)
        || '-- 3) Activer les tasks' || CHR(10)
        || COALESCE((SELECT LISTAGG('ALTER TASK ' || TASK_FQN || ' RESUME;', CHR(10))
                     FROM S WHERE ROOT_FQN IS NULL), '')
        || COALESCE((SELECT LISTAGG(DISTINCT 'SELECT SYSTEM$TASK_DEPENDENTS_ENABLE(''' || ROOT_FQN || ''');'
                                    || CHR(10) || 'ALTER TASK ' || ROOT_FQN || ' RESUME;', CHR(10))
                     FROM S WHERE ROOT_FQN IS NOT NULL), '')
    INTO :v_script;

    RETURN COALESCE(v_script, 'Aucun flux IS_NEW = TRUE trouvé pour ce schéma / cette table (ou table cible introuvable).');
END;

-- Utilisation : tous les flux du schéma, ou un seul
-- CALL BD_LEGACY_SDD_C3.BSPOC.SP_GEN_SCRIPT_TASKS('BSPOC');
-- CALL BD_LEGACY_SDD_C3.BSPOC.SP_GEN_SCRIPT_TASKS('BSPOC', 'CLIENT');
-- Puis cliquer sur la cellule du résultat, copier, coller dans un worksheet et exécuter.
