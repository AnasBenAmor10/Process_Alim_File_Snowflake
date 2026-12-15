-- =====================================================================
-- 02 - Vue génératrice des tasks de chargement
-- La structure (colonnes, ordre, types) est lue dans INFORMATION_SCHEMA
-- des tables cibles existantes : pas de table de description des colonnes.
-- Modes : APPEND (FORCE=FALSE) | TRUNCATE ou FULL (TRUNCATE + FORCE=TRUE)
-- =====================================================================
CREATE OR REPLACE VIEW BD_LEGACY_SDD_C3.BSPOC.V_OME_TSK_COPIE AS
WITH COLS AS (   -- structure lue sur les tables cibles existantes
    SELECT
        TABLE_SCHEMA  AS SCHEMA_BD,
        TABLE_NAME    AS NOM_TABLE,
        LISTAGG(COLUMN_NAME, ', ') WITHIN GROUP (ORDER BY ORDINAL_POSITION) AS FIELD_LIST_INTO,
        LISTAGG(
            CASE
                WHEN DATA_TYPE = 'TEXT'   THEN 't.$' || ORDINAL_POSITION
                WHEN DATA_TYPE = 'NUMBER' THEN 't.$' || ORDINAL_POSITION
                     || '::NUMBER(' || NUMERIC_PRECISION || ',' || NUMERIC_SCALE || ')'
                ELSE 't.$' || ORDINAL_POSITION || '::' || DATA_TYPE
            END, ', ') WITHIN GROUP (ORDER BY ORDINAL_POSITION) AS FIELD_LIST
    FROM BD_LEGACY_SDD_C3.INFORMATION_SCHEMA.COLUMNS
    WHERE COLUMN_NAME NOT IN ('NOM_FICHIER', 'DT_INSERT')
    GROUP BY TABLE_SCHEMA, TABLE_NAME
),
F AS (
    SELECT *,
           'BD_LEGACY_SDD_C3' AS NOM_BD,
           UPPER(MODE_CHARGEMENT) IN ('FULL', 'TRUNCATE') AS IS_FULL
    FROM BD_LEGACY_SDD_C3.BSPOC.META_TABLE_FICHIER
    WHERE IS_NEW = TRUE
),
T AS (
    SELECT F.*, C.FIELD_LIST, C.FIELD_LIST_INTO,
           F.NOM_BD || '.' || F.SCHEMA_BD || '.' || F.NOM_TABLE AS TABLE_FQN,
           F.NOM_BD || '.' || F.SCHEMA_BD || '.tsk_copie_' || F.NOM_TABLE
               || IFF(F.IS_FULL, '_FULL', '')                   AS TASK_FQN,
           IFF(NULLIF(F.ROOT_TASK, '') IS NULL, NULL,
               F.NOM_BD || '.' || F.SCHEMA_BD || '.' || F.ROOT_TASK) AS ROOT_FQN
    FROM F
    JOIN COLS C
      ON C.NOM_TABLE = UPPER(F.NOM_TABLE)
     AND C.SCHEMA_BD = UPPER(F.SCHEMA_BD)
)
SELECT
    NOM_TABLE, SCHEMA_BD, NOM_BD, TASK_FQN, ROOT_FQN,
    'CREATE OR REPLACE TASK ' || TASK_FQN
    || ' WAREHOUSE = ' || WAREHOUSE || ' '
    || IFF(ROOT_FQN IS NULL,
           'SCHEDULE = ''USING CRON ' || REPLACE(PLANIFICATION, '''', '') || '''',
           'AFTER ' || ROOT_FQN)
    || ' AS BEGIN ALTER SESSION SET TIMEZONE = ''Europe/Paris''; '
    || IFF(IS_FULL, 'TRUNCATE TABLE ' || TABLE_FQN || '; ', '')
    || 'COPY INTO ' || TABLE_FQN || ' (' || FIELD_LIST_INTO || ', NOM_FICHIER, DT_INSERT) FROM ('
    || 'SELECT ' || FIELD_LIST
    || ', REGEXP_SUBSTR(METADATA$FILENAME, ''[^/]+$'') AS NOM_FICHIER, CURRENT_TIMESTAMP() AS DT_INSERT '
    || 'FROM @' || NOM_STAGE || ' t) FILE_FORMAT = (TYPE=' || TYPE_FICHIER
    || ', FIELD_DELIMITER=''' || SEPARATEUR || ''''
    || ', RECORD_DELIMITER=''\\n'''
    || ', SKIP_HEADER=' || COALESCE(SKIP_HEADER, 0)
    || ', FIELD_OPTIONALLY_ENCLOSED_BY='
    || IFF(NULLIF(FIELD_OPTIONALLY_ENCLOSED_BY, '') IS NULL, 'NONE', '''' || FIELD_OPTIONALLY_ENCLOSED_BY || '''')
    || ', MULTI_LINE=TRUE, ESCAPE=''\\\\'', ESCAPE_UNENCLOSED_FIELD=NONE'
    || ', EMPTY_FIELD_AS_NULL=TRUE, TRIM_SPACE=TRUE'
    || IFF(NULL_IF = TRUE, ', NULL_IF = ('''')', '')
    || ') PATTERN = ''' || "PATTERN" || ''''
    || ' FORCE = ' || IFF(IS_FULL, 'TRUE', 'FALSE')
    || ' ON_ERROR=''CONTINUE''; END;'  AS SCRIPT_OME
FROM T;
