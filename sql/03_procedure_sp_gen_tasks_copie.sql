-- =====================================================================
-- 03 - Procédure de génération / activation des tasks
-- P_DRY_RUN = TRUE  : génère et journalise les scripts, n'exécute rien
-- P_DRY_RUN = FALSE : crée les tasks, les active, passe IS_NEW à FALSE
-- =====================================================================
CREATE OR REPLACE PROCEDURE BD_LEGACY_SDD_C3.BSPOC.SP_GEN_TASKS_COPIE(
    P_SCHEMA_BD VARCHAR,
    P_NOM_TABLE VARCHAR DEFAULT NULL,   -- NULL = tous les flux IS_NEW du schéma
    P_DRY_RUN   BOOLEAN DEFAULT TRUE    -- TRUE = génère et journalise, n'exécute rien
)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
DECLARE
    v_run VARCHAR DEFAULT UUID_STRING();
    v_ok  INTEGER DEFAULT 0;
    v_ko  INTEGER DEFAULT 0;
    v_sql VARCHAR;

    c1 CURSOR FOR
        SELECT NOM_TABLE, TASK_FQN, ROOT_FQN, SCRIPT_OME
        FROM BD_LEGACY_SDD_C3.BSPOC.V_OME_TSK_COPIE
        WHERE UPPER(SCHEMA_BD) = UPPER(?)
          AND (? IS NULL OR UPPER(NOM_TABLE) = UPPER(?));

    c2 CURSOR FOR
        SELECT TASK_FQN, ROOT_FQN
        FROM BD_LEGACY_SDD_C3.BSPOC.META_GEN_LOG
        WHERE RUN_ID = ? AND STATUT = 'CREATED';
BEGIN
    -- 0) flux dont la table cible est introuvable : signalés, pas ignorés en silence
    INSERT INTO BD_LEGACY_SDD_C3.BSPOC.META_GEN_LOG (RUN_ID, NOM_TABLE, STATUT, MESSAGE)
    SELECT :v_run, F.NOM_TABLE, 'ERROR', 'Table ' || F.NOM_TABLE || ' introuvable dans ' || F.SCHEMA_BD
    FROM BD_LEGACY_SDD_C3.BSPOC.META_TABLE_FICHIER F
    WHERE F.IS_NEW = TRUE
      AND UPPER(F.SCHEMA_BD) = UPPER(:P_SCHEMA_BD)
      AND (:P_NOM_TABLE IS NULL OR UPPER(F.NOM_TABLE) = UPPER(:P_NOM_TABLE))
      AND NOT EXISTS (SELECT 1 FROM BD_LEGACY_SDD_C3.BSPOC.V_OME_TSK_COPIE V
                      WHERE V.NOM_TABLE = F.NOM_TABLE AND V.SCHEMA_BD = F.SCHEMA_BD);
    v_ko := v_ko + SQLROWCOUNT;

    -- 1) création des tasks
    OPEN c1 USING (P_SCHEMA_BD, P_NOM_TABLE, P_NOM_TABLE);
    FOR r IN c1 DO
        BEGIN
            IF (P_DRY_RUN) THEN
                INSERT INTO BD_LEGACY_SDD_C3.BSPOC.META_GEN_LOG
                    (RUN_ID, NOM_TABLE, TASK_FQN, ROOT_FQN, STATUT, SCRIPT)
                SELECT :v_run, :r.NOM_TABLE, :r.TASK_FQN, :r.ROOT_FQN, 'DRY_RUN', :r.SCRIPT_OME;
            ELSE
                IF (r.ROOT_FQN IS NOT NULL) THEN   -- le parent doit être suspendu pour ajouter un enfant
                    v_sql := 'ALTER TASK IF EXISTS ' || r.ROOT_FQN || ' SUSPEND';
                    EXECUTE IMMEDIATE :v_sql;
                END IF;

                v_sql := r.SCRIPT_OME;
                EXECUTE IMMEDIATE :v_sql;

                INSERT INTO BD_LEGACY_SDD_C3.BSPOC.META_GEN_LOG
                    (RUN_ID, NOM_TABLE, TASK_FQN, ROOT_FQN, STATUT, SCRIPT)
                SELECT :v_run, :r.NOM_TABLE, :r.TASK_FQN, :r.ROOT_FQN, 'CREATED', :r.SCRIPT_OME;
            END IF;
            v_ok := v_ok + 1;
        EXCEPTION
            WHEN OTHER THEN
                v_ko := v_ko + 1;
                INSERT INTO BD_LEGACY_SDD_C3.BSPOC.META_GEN_LOG
                    (RUN_ID, NOM_TABLE, TASK_FQN, ROOT_FQN, STATUT, MESSAGE, SCRIPT)
                SELECT :v_run, :r.NOM_TABLE, :r.TASK_FQN, :r.ROOT_FQN, 'ERROR', :SQLERRM, :r.SCRIPT_OME;
        END;
    END FOR;

    -- 2) activation puis IS_NEW = FALSE
    IF (NOT P_DRY_RUN) THEN
        OPEN c2 USING (v_run);
        FOR t IN c2 DO
            BEGIN
                IF (t.ROOT_FQN IS NULL) THEN
                    v_sql := 'ALTER TASK ' || t.TASK_FQN || ' RESUME';
                    EXECUTE IMMEDIATE :v_sql;
                ELSE
                    v_sql := 'SELECT SYSTEM$TASK_DEPENDENTS_ENABLE(''' || t.ROOT_FQN || ''')';
                    EXECUTE IMMEDIATE :v_sql;
                    v_sql := 'ALTER TASK ' || t.ROOT_FQN || ' RESUME';
                    EXECUTE IMMEDIATE :v_sql;
                END IF;
                UPDATE BD_LEGACY_SDD_C3.BSPOC.META_GEN_LOG
                   SET STATUT = 'RESUMED'
                 WHERE RUN_ID = :v_run AND TASK_FQN = :t.TASK_FQN AND STATUT = 'CREATED';
            EXCEPTION
                WHEN OTHER THEN
                    v_ko := v_ko + 1;
                    INSERT INTO BD_LEGACY_SDD_C3.BSPOC.META_GEN_LOG
                        (RUN_ID, TASK_FQN, ROOT_FQN, STATUT, MESSAGE)
                    SELECT :v_run, :t.TASK_FQN, :t.ROOT_FQN, 'ERROR', :SQLERRM;
            END;
        END FOR;

        UPDATE BD_LEGACY_SDD_C3.BSPOC.META_TABLE_FICHIER F
           SET IS_NEW = FALSE
          FROM BD_LEGACY_SDD_C3.BSPOC.META_GEN_LOG L
         WHERE L.RUN_ID = :v_run AND L.STATUT = 'RESUMED'
           AND L.NOM_TABLE = F.NOM_TABLE
           AND UPPER(F.SCHEMA_BD) = UPPER(:P_SCHEMA_BD);
    END IF;

    RETURN 'RUN_ID=' || v_run || ' | OK=' || v_ok || ' | KO=' || v_ko
           || IFF(P_DRY_RUN, ' | DRY_RUN (rien exécuté)', '');
END;
