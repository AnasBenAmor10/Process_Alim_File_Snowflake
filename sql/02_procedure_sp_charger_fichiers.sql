-- =====================================================================
-- 02 - SP_CHARGER_FICHIERS : charge une liste de fichiers d'un stage
--
-- Entrée  : P_FICHIERS = la liste complète renvoyée par Airflow, en UN seul appel
--           (tous stages confondus). Chaque élément du tableau peut être :
--             - un chemin complet  '@BD.SCHEMA.STAGE/chemin/fichier.csv'
--             - un objet           {"stage": "BD.SCHEMA.STAGE", "fichier": "chemin/fichier.csv"}
--             - un chemin relatif  'chemin/fichier.csv'  (utilise alors P_STAGE, facultatif)
-- Étapes  : 1. rapprochement fichier -> règle (META_TABLE_FICHIER)
--           2. regroupement par table cible
--           3. chargement : TRUNCATE (via table temporaire + SWAP) ou APPEND
--           4. journalisation (LOG_RUN, LOG_FICHIER)
-- Sortie  : VARIANT (JSON) ; exception si au moins un fichier est en échec
--           et P_ERREUR_SI_KO = TRUE (pour qu'Airflow détecte l'échec).
-- Statuts fichier : CHARGE, CHARGE_PARTIEL, DEJA_CHARGE, ERREUR, ANNULE,
--                   NON_RECONNU, AMBIGU, A_CHARGER (DRY_RUN)
-- =====================================================================
CREATE OR REPLACE PROCEDURE BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(
    P_FICHIERS     ARRAY,
    P_STAGE        VARCHAR DEFAULT NULL,   -- stage par défaut pour les chemins relatifs (facultatif)
    P_DRY_RUN      BOOLEAN DEFAULT FALSE,
    P_ERREUR_SI_KO BOOLEAN DEFAULT TRUE
)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    e_ko     EXCEPTION (-20001, 'SP_CHARGER_FICHIERS : au moins un fichier en échec. Voir BSPOC.LOG_RUN et BSPOC.LOG_FICHIER (dernier RUN_ID pour ce stage).');
    e_param  EXCEPTION (-20002, 'SP_CHARGER_FICHIERS : parametres invalides (liste de fichiers absente).');
    e_table  EXCEPTION (-20003, 'Table cible introuvable ou sans colonne dans INFORMATION_SCHEMA.');
    e_config EXCEPTION (-20004, 'Configuration invalide : modes de chargement differents ou mode inconnu pour cette table.');

    v_run        VARCHAR DEFAULT UUID_STRING();
    v_suffixe    VARCHAR;
    v_stage      VARCHAR;
    v_stages     VARCHAR;
    v_statut     VARCHAR;
    v_sql        VARCHAR;
    v_err        VARCHAR;
    v_qid        VARCHAR;
    v_schema     VARCHAR;
    v_table      VARCHAR;
    v_tbl        VARCHAR;
    v_stg_tbl    VARCHAR;
    v_target     VARCHAR;
    v_cols_into  VARCHAR;
    v_cols_sel   VARCHAR;
    v_ff         VARCHAR;
    v_files_list VARCHAR;
    v_files_arr  ARRAY;
    v_full       BOOLEAN;
    v_t0         TIMESTAMP_NTZ;
    v_off        INTEGER;
    v_n          INTEGER;
    v_dummy      INTEGER;
    v_nb_recus   INTEGER DEFAULT 0;
    v_nb_err_tbl INTEGER DEFAULT 0;
    v_nb_ok      INTEGER DEFAULT 0;
    v_nb_deja    INTEGER DEFAULT 0;
    v_nb_ko      INTEGER DEFAULT 0;
    v_nb_nr      INTEGER DEFAULT 0;
    v_nb_amb     INTEGER DEFAULT 0;
    v_total      NUMBER DEFAULT 0;
    rs_t         RESULTSET;
    rs_r         RESULTSET;
BEGIN
    ALTER SESSION SET TIMEZONE = 'Europe/Paris';

    v_stage   := UPPER(LTRIM(TRIM(COALESCE(P_STAGE, '')), '@'));   -- stage par défaut, facultatif
    v_suffixe := UPPER(LEFT(REPLACE(v_run, '-', ''), 8));
    IF (P_FICHIERS IS NULL) THEN
        RAISE e_param;
    END IF;

    INSERT INTO BD_LEGACY_SDD_C3.BSPOC.LOG_RUN (RUN_ID, DT_DEBUT, DRY_RUN, STATUT)
    SELECT :v_run, CURRENT_TIMESTAMP(), :P_DRY_RUN, 'EN_COURS';

    -- 1) Liste reçue : on en tire (stage, fichier), dédoublonné
    --    Stage absent ou invalide => STAGE NULL => le fichier sera NON_RECONNU
    CREATE OR REPLACE TEMPORARY TABLE TMP_FICHIERS AS
        WITH L AS (
            SELECT TRIM(f.VALUE::VARCHAR) AS CHEMIN, IS_OBJECT(f.VALUE) AS EST_OBJ, f.VALUE AS V
            FROM TABLE(FLATTEN(INPUT => :P_FICHIERS)) f
            WHERE f.VALUE IS NOT NULL
        ),
        P AS (
            SELECT
                CASE WHEN EST_OBJ THEN UPPER(LTRIM(TRIM(V:stage::VARCHAR), '@'))
                     WHEN CHEMIN LIKE '@%' THEN UPPER(SPLIT_PART(LTRIM(CHEMIN, '@'), '/', 1))
                     ELSE NULLIF(:v_stage, '') END AS S,
                LTRIM(CASE WHEN EST_OBJ THEN TRIM(COALESCE(V:fichier::VARCHAR, V:file::VARCHAR, V:path::VARCHAR))
                           WHEN CHEMIN LIKE '@%' THEN SUBSTR(LTRIM(CHEMIN, '@'),
                                                             LENGTH(SPLIT_PART(LTRIM(CHEMIN, '@'), '/', 1)) + 2)
                           ELSE CHEMIN END, '/') AS NOM_FICHIER
            FROM L
        )
        SELECT DISTINCT IFF(REGEXP_LIKE(S, '^[A-Za-z0-9_.$"]+$'), S, NULL) AS STAGE, NOM_FICHIER
        FROM P
        WHERE NOM_FICHIER IS NOT NULL AND NOM_FICHIER <> '';
    SELECT COUNT(*) INTO :v_nb_recus FROM TMP_FICHIERS;
    SELECT LISTAGG(DISTINCT STAGE, ', ') INTO :v_stages FROM TMP_FICHIERS;

    -- 2) Rapprochement fichier -> règle (stage + regex sur le chemin relatif)
    CREATE OR REPLACE TEMPORARY TABLE TMP_MATCH AS
        SELECT t.STAGE, t.NOM_FICHIER,
               COUNT(r.NOM_TABLE) OVER (PARTITION BY t.STAGE, t.NOM_FICHIER) AS NB_REGLES,
               UPPER(r.SCHEMA_BD)                                   AS SCHEMA_BD,
               UPPER(r.NOM_TABLE)                                   AS NOM_TABLE,
               r."PATTERN"                                          AS PATTERN,
               UPPER(COALESCE(r.MODE_CHARGEMENT, 'TRUNCATE'))       AS MODE_CH,
               r.TYPE_FICHIER, r.SEPARATEUR, r.SKIP_HEADER,
               r.FIELD_OPTIONALLY_ENCLOSED_BY                       AS ENCLOSED,
               r.NULL_IF,
               IFF(UPPER(r.ON_ERROR) IN ('ABORT_STATEMENT', 'CONTINUE', 'SKIP_FILE'),
                   UPPER(r.ON_ERROR), 'ABORT_STATEMENT')            AS ON_ERR
        FROM TMP_FICHIERS t
        LEFT JOIN BD_LEGACY_SDD_C3.BSPOC.META_TABLE_FICHIER r
               ON COALESCE(r.ACTIF, TRUE) = TRUE
              AND UPPER(LTRIM(r.NOM_STAGE, '@')) = t.STAGE
              AND REGEXP_LIKE(t.NOM_FICHIER, r."PATTERN");

    -- Fichiers sans règle, ou avec plusieurs règles : refusés
    INSERT INTO BD_LEGACY_SDD_C3.BSPOC.LOG_FICHIER
        (RUN_ID, STAGE, NOM_FICHIER, STATUT, MESSAGE, DT_DEBUT, DT_FIN)
    SELECT :v_run, STAGE, NOM_FICHIER,
           IFF(MAX(NB_REGLES) = 0, 'NON_RECONNU', 'AMBIGU'),
           IFF(MAX(NB_REGLES) = 0,
               IFF(STAGE IS NULL, 'Stage non precise ou invalide',
                   'Aucune regle active ne correspond a ce fichier'),
               'Plusieurs regles correspondent : ' || LISTAGG(SCHEMA_BD || '.' || NOM_TABLE, ', ')),
           CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()
    FROM TMP_MATCH
    WHERE NB_REGLES <> 1
    GROUP BY STAGE, NOM_FICHIER;

    IF (P_DRY_RUN) THEN
        -- DRY_RUN : on indique seulement ce qui serait chargé
        INSERT INTO BD_LEGACY_SDD_C3.BSPOC.LOG_FICHIER
            (RUN_ID, STAGE, NOM_FICHIER, TABLE_CIBLE, PATTERN, STATUT, MESSAGE, DT_DEBUT, DT_FIN)
        SELECT :v_run, STAGE, NOM_FICHIER,
               'BD_LEGACY_SDD_C3.' || SCHEMA_BD || '.' || NOM_TABLE, PATTERN, 'A_CHARGER',
               'Mode ' || MODE_CH, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()
        FROM TMP_MATCH
        WHERE NB_REGLES = 1;
    ELSE
        CREATE OR REPLACE TEMPORARY TABLE TMP_RES (
            STAGE VARCHAR, NOM_FICHIER VARCHAR, PATTERN VARCHAR, STATUT VARCHAR,
            LIGNES_PARSEES NUMBER, LIGNES_CHARGEES NUMBER, LIGNES_ERREUR NUMBER,
            PREMIERE_ERREUR VARCHAR, QUERY_ID VARCHAR, MESSAGE VARCHAR);
        CREATE OR REPLACE TEMPORARY TABLE TMP_COPY (
            FILE VARCHAR, STATUT VARCHAR, ROWS_PARSED NUMBER, ROWS_LOADED NUMBER,
            ERROR_LIMIT NUMBER, ERRORS_SEEN NUMBER, FIRST_ERROR VARCHAR);

        -- 3) Une table cible à la fois
        rs_t := (SELECT SCHEMA_BD, NOM_TABLE,
                        COUNT(DISTINCT MODE_CH) AS NB_MODES,
                        MIN(MODE_CH)            AS MODE_CH
                 FROM TMP_MATCH
                 WHERE NB_REGLES = 1
                 GROUP BY SCHEMA_BD, NOM_TABLE);

        FOR t IN rs_t DO
            v_schema  := t.SCHEMA_BD;
            v_table   := t.NOM_TABLE;
            v_tbl     := 'BD_LEGACY_SDD_C3.' || v_schema || '.' || v_table;
            v_stg_tbl := v_tbl || '_STG_' || v_suffixe;
            v_full    := FALSE;
            v_t0      := CURRENT_TIMESTAMP();
            TRUNCATE TABLE TMP_RES;

            BEGIN
                IF (t.NB_MODES > 1 OR t.MODE_CH NOT IN ('TRUNCATE', 'FULL', 'APPEND')) THEN
                    RAISE e_config;
                END IF;
                IF (t.MODE_CH IN ('TRUNCATE', 'FULL')) THEN
                    v_full := TRUE;
                END IF;

                -- Colonnes de la table cible (ordre = ordre des colonnes du fichier)
                SELECT LISTAGG(COLUMN_NAME, ', ') WITHIN GROUP (ORDER BY ORDINAL_POSITION),
                       LISTAGG(CASE
                                   WHEN DATA_TYPE = 'TEXT'   THEN 't.$' || ORDINAL_POSITION
                                   WHEN DATA_TYPE = 'NUMBER' THEN 't.$' || ORDINAL_POSITION
                                        || '::NUMBER(' || NUMERIC_PRECISION || ',' || NUMERIC_SCALE || ')'
                                   ELSE 't.$' || ORDINAL_POSITION || '::' || DATA_TYPE
                               END, ', ') WITHIN GROUP (ORDER BY ORDINAL_POSITION)
                  INTO :v_cols_into, :v_cols_sel
                  FROM BD_LEGACY_SDD_C3.INFORMATION_SCHEMA.COLUMNS
                 WHERE TABLE_SCHEMA = :v_schema
                   AND TABLE_NAME   = :v_table
                   AND COLUMN_NAME NOT IN ('NOM_FICHIER', 'DT_INSERT');
                IF (v_cols_into IS NULL) THEN
                    RAISE e_table;
                END IF;

                -- Mode TRUNCATE : on charge dans une copie vide, échangée avec la vraie table si tout est OK
                IF (v_full) THEN
                    v_sql := 'CREATE OR REPLACE TABLE ' || v_stg_tbl || ' LIKE ' || v_tbl || ' COPY GRANTS';
                    EXECUTE IMMEDIATE :v_sql;
                    v_target := v_stg_tbl;
                ELSE
                    v_target := v_tbl;
                END IF;

                -- Une règle (pattern + format) à la fois, par paquets de 1000 fichiers
                rs_r := (SELECT STAGE, PATTERN, TYPE_FICHIER, SEPARATEUR, SKIP_HEADER, ENCLOSED, NULL_IF, ON_ERR,
                                ARRAY_AGG(NOM_FICHIER) AS FICHIERS
                         FROM TMP_MATCH
                         WHERE NB_REGLES = 1 AND SCHEMA_BD = :v_schema AND NOM_TABLE = :v_table
                         GROUP BY STAGE, PATTERN, TYPE_FICHIER, SEPARATEUR, SKIP_HEADER, ENCLOSED, NULL_IF, ON_ERR);

                FOR g IN rs_r DO
                    v_files_arr := g.FICHIERS;
                    v_n   := ARRAY_SIZE(v_files_arr);
                    v_off := 0;
                    v_ff  := 'TYPE=' || g.TYPE_FICHIER
                          || ', FIELD_DELIMITER=''' || g.SEPARATEUR || ''''
                          || ', RECORD_DELIMITER=''\\n'''
                          || ', SKIP_HEADER=' || COALESCE(g.SKIP_HEADER, 0)
                          || ', FIELD_OPTIONALLY_ENCLOSED_BY='
                          || IFF(NULLIF(g.ENCLOSED, '') IS NULL, 'NONE', '''' || g.ENCLOSED || '''')
                          || ', MULTI_LINE=TRUE, ESCAPE=''\\\\'', ESCAPE_UNENCLOSED_FIELD=NONE'
                          || ', EMPTY_FIELD_AS_NULL=TRUE, TRIM_SPACE=TRUE'
                          || IFF(g.NULL_IF = TRUE, ', NULL_IF = ('''')', '');

                    WHILE (v_off < v_n) DO
                        SELECT ARRAY_TO_STRING(
                                   TRANSFORM(ARRAY_SLICE(:v_files_arr, :v_off, :v_off + 1000),
                                             x -> '''' || REPLACE(x::VARCHAR, '''', '''''') || ''''), ',')
                          INTO :v_files_list;

                        v_sql := 'COPY INTO ' || v_target || ' (' || v_cols_into || ', NOM_FICHIER, DT_INSERT) FROM ('
                              || 'SELECT ' || v_cols_sel
                              || ', REGEXP_SUBSTR(METADATA$FILENAME, ''[^/]+$'') AS NOM_FICHIER, CURRENT_TIMESTAMP() AS DT_INSERT '
                              || 'FROM @' || g.STAGE || ' t) FILES = (' || v_files_list || ') '
                              || 'FILE_FORMAT = (' || v_ff || ') ON_ERROR = ' || g.ON_ERR;

                        BEGIN
                            EXECUTE IMMEDIATE :v_sql;
                            v_qid := LAST_QUERY_ID();

                            -- Une ligne par fichier traité (file, status, rows_parsed, rows_loaded, ...)
                            TRUNCATE TABLE TMP_COPY;
                            BEGIN
                                INSERT INTO TMP_COPY
                                SELECT $1, $2, $3, $4, $5, $6, $7 FROM TABLE(RESULT_SCAN(:v_qid));
                            EXCEPTION
                                WHEN OTHER THEN
                                    -- aucun fichier traité : le résultat n'a qu'une colonne
                                    v_dummy := 0;
                            END;

                            INSERT INTO TMP_RES
                                (STAGE, NOM_FICHIER, PATTERN, STATUT, LIGNES_PARSEES, LIGNES_CHARGEES, LIGNES_ERREUR,
                                 PREMIERE_ERREUR, QUERY_ID, MESSAGE)
                            SELECT :g.STAGE, f.VALUE::VARCHAR, :g.PATTERN,
                                   CASE WHEN c.FILE IS NULL            THEN IFF(:v_full, 'ERREUR', 'DEJA_CHARGE')
                                        WHEN c.STATUT = 'LOADED'           THEN 'CHARGE'
                                        WHEN c.STATUT = 'PARTIALLY_LOADED' THEN 'CHARGE_PARTIEL'
                                        ELSE 'ERREUR' END,
                                   COALESCE(c.ROWS_PARSED, 0), COALESCE(c.ROWS_LOADED, 0), COALESCE(c.ERRORS_SEEN, 0),
                                   c.FIRST_ERROR, :v_qid,
                                   IFF(c.FILE IS NULL,
                                       IFF(:v_full, 'Fichier absent du resultat du COPY', 'Fichier deja charge (ignore)'),
                                       NULL)
                            FROM TABLE(FLATTEN(INPUT => ARRAY_SLICE(:v_files_arr, :v_off, :v_off + 1000))) f
                            LEFT JOIN TMP_COPY c
                                   ON ENDS_WITH(LOWER(c.FILE), LOWER(f.VALUE::VARCHAR));
                        EXCEPTION
                            WHEN OTHER THEN
                                v_err := SQLERRM;
                                INSERT INTO TMP_RES
                                    (STAGE, NOM_FICHIER, PATTERN, STATUT, LIGNES_PARSEES, LIGNES_CHARGEES, LIGNES_ERREUR, MESSAGE)
                                SELECT :g.STAGE, f.VALUE::VARCHAR, :g.PATTERN, 'ERREUR', 0, 0, 0, :v_err
                                FROM TABLE(FLATTEN(INPUT => ARRAY_SLICE(:v_files_arr, :v_off, :v_off + 1000))) f;
                        END;

                        v_off := v_off + 1000;
                    END WHILE;
                END FOR;

                -- Fin de table : on n'échange que si tout est en ordre
                SELECT COUNT_IF(STATUT = 'ERREUR') INTO :v_nb_err_tbl FROM TMP_RES;
                IF (v_full) THEN
                    IF (v_nb_err_tbl = 0) THEN
                        v_sql := 'ALTER TABLE ' || v_tbl || ' SWAP WITH ' || v_stg_tbl;
                        EXECUTE IMMEDIATE :v_sql;
                    ELSE
                        UPDATE TMP_RES
                           SET STATUT  = 'ANNULE',
                               MESSAGE = 'Table non remplacee : un fichier de cette table est en erreur'
                         WHERE STATUT IN ('CHARGE', 'CHARGE_PARTIEL');
                    END IF;
                    v_sql := 'DROP TABLE IF EXISTS ' || v_stg_tbl;   -- copie temporaire (ou ancienne table après SWAP)
                    EXECUTE IMMEDIATE :v_sql;
                END IF;

            EXCEPTION
                WHEN OTHER THEN
                    -- erreur au niveau de la table (config, table absente, SWAP...) : tous ses fichiers en ERREUR
                    v_err := SQLERRM;
                    IF (v_full) THEN
                        v_sql := 'DROP TABLE IF EXISTS ' || v_stg_tbl;
                        EXECUTE IMMEDIATE :v_sql;
                    END IF;
                    TRUNCATE TABLE TMP_RES;
                    INSERT INTO TMP_RES (STAGE, NOM_FICHIER, PATTERN, STATUT, LIGNES_PARSEES, LIGNES_CHARGEES, LIGNES_ERREUR, MESSAGE)
                    SELECT STAGE, NOM_FICHIER, PATTERN, 'ERREUR', 0, 0, 0, :v_err
                    FROM TMP_MATCH
                    WHERE NB_REGLES = 1 AND SCHEMA_BD = :v_schema AND NOM_TABLE = :v_table;
            END;

            INSERT INTO BD_LEGACY_SDD_C3.BSPOC.LOG_FICHIER
                (RUN_ID, STAGE, NOM_FICHIER, TABLE_CIBLE, PATTERN, STATUT, LIGNES_PARSEES, LIGNES_CHARGEES,
                 LIGNES_ERREUR, PREMIERE_ERREUR, QUERY_ID, MESSAGE, DT_DEBUT, DT_FIN)
            SELECT :v_run, STAGE, NOM_FICHIER, :v_tbl, PATTERN, STATUT, LIGNES_PARSEES, LIGNES_CHARGEES,
                   LIGNES_ERREUR, PREMIERE_ERREUR, QUERY_ID, MESSAGE, :v_t0, CURRENT_TIMESTAMP()
            FROM TMP_RES;
        END FOR;
    END IF;

    -- 4) Clôture du run
    SELECT COUNT_IF(STATUT IN ('CHARGE', 'CHARGE_PARTIEL', 'A_CHARGER')),
           COUNT_IF(STATUT = 'DEJA_CHARGE'),
           COUNT_IF(STATUT IN ('ERREUR', 'ANNULE')),
           COUNT_IF(STATUT = 'NON_RECONNU'),
           COUNT_IF(STATUT = 'AMBIGU'),
           COALESCE(SUM(LIGNES_CHARGEES), 0)
      INTO :v_nb_ok, :v_nb_deja, :v_nb_ko, :v_nb_nr, :v_nb_amb, :v_total
      FROM BD_LEGACY_SDD_C3.BSPOC.LOG_FICHIER
     WHERE RUN_ID = :v_run;

    IF (v_nb_recus = 0) THEN
        v_statut := 'AUCUN_FICHIER';
    ELSEIF (v_nb_ko + v_nb_nr + v_nb_amb = 0) THEN
        v_statut := IFF(P_DRY_RUN, 'DRY_RUN', 'OK');
    ELSEIF (v_nb_ok + v_nb_deja > 0) THEN
        v_statut := 'PARTIEL';
    ELSE
        v_statut := 'KO';
    END IF;

    UPDATE BD_LEGACY_SDD_C3.BSPOC.LOG_RUN
       SET DT_FIN = CURRENT_TIMESTAMP(), STAGE = :v_stages, NB_FICHIERS_RECUS = :v_nb_recus, NB_CHARGES = :v_nb_ok,
           NB_DEJA_CHARGES = :v_nb_deja, NB_ERREURS = :v_nb_ko, NB_NON_RECONNUS = :v_nb_nr,
           NB_AMBIGUS = :v_nb_amb, TOTAL_LIGNES = :v_total, STATUT = :v_statut
     WHERE RUN_ID = :v_run;

    -- Échec visible côté Airflow : exception après avoir tout journalisé
    IF (P_ERREUR_SI_KO AND NOT P_DRY_RUN AND v_statut IN ('PARTIEL', 'KO')) THEN
        RAISE e_ko;
    END IF;

    RETURN OBJECT_CONSTRUCT(
        'run_id', v_run, 'statut', v_statut, 'stages', v_stages, 'dry_run', P_DRY_RUN,
        'nb_fichiers_recus', v_nb_recus, 'nb_charges', v_nb_ok, 'nb_deja_charges', v_nb_deja,
        'nb_erreurs', v_nb_ko, 'nb_non_reconnus', v_nb_nr, 'nb_ambigus', v_nb_amb,
        'total_lignes', v_total);

EXCEPTION
    WHEN STATEMENT_ERROR THEN
        -- erreur SQL inattendue : on ferme le run proprement puis on relance l'erreur
        v_err := SQLERRM;
        UPDATE BD_LEGACY_SDD_C3.BSPOC.LOG_RUN
           SET DT_FIN = CURRENT_TIMESTAMP(), STATUT = 'KO', MESSAGE = :v_err
         WHERE RUN_ID = :v_run;
        RAISE;
END;
$$;
