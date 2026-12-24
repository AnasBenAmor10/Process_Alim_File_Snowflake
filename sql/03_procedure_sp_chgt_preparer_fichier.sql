-- =====================================================================
-- 03 - SP_CHGT_PREPARER_FICHIER : lit, contrôle et charge UN fichier en table temporaire
--
-- Appelée par SP_CHARGER_FICHIERS, une fois par fichier, dans la session de l'appelant.
-- Elle ne touche jamais la table finale : elle remplit la table temporaire typée
-- TMP_CHGT_CIBLE (créée par l'orchestrateur, ou ici si la table finale n'existe pas encore).
--
-- Étapes :
--   1. Lecture de la règle (META_CHARGEMENT_FICHIER) et détection du format (extension)
--   2. XLSX : conversion en CSV (SP_CHGT_CONVERTIR_XLSX_EN_CSV) ; CSV : lecture directe
--   3. COPY INTO brut : toutes les lignes, tous les champs en texte (TMP_CHGT_BRUT)
--   4. Contrôles de lecture : lignes rejetées, en-tête présent, fichier vide, lignes vides
--   5. Contrôles de structure : en-tête vs colonnes de la table (manquante, en plus, doublon,
--      ordre), nombre de champs par ligne
--   6. Table absente : définition de la structure à partir du fichier
--   7. Contrôles de données : type, longueur, NULL interdit (un seul passage sur le fichier)
--   8. Insertion des lignes converties dans TMP_CHGT_CIBLE
--   9. Journalisation : LOG_CHARGEMENT_FICHIER (statut VALIDE ou ERREUR) et LOG_CHARGEMENT_ERREUR
--
-- Tables de session utilisées (TEMPORARY, dans ED_UPLOADS) :
--   TMP_CHGT_COLONNES_CIBLE (préparée par l'orchestrateur), TMP_CHGT_CIBLE,
--   TMP_CHGT_BRUT, TMP_CHGT_COLONNES_FICHIER, TMP_CHGT_MAPPING, TMP_CHGT_INFERENCE, TMP_CHGT_ANOMALIES
-- Sortie : VARIANT {statut, nb_lignes_fichier, nb_lignes_table_temporaire, nb_erreurs, nb_avertissements}
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA ED_UPLOADS;
CREATE OR REPLACE PROCEDURE SP_CHGT_PREPARER_FICHIER(
    P_ID_EXECUTION VARCHAR,
    P_ID_REGLE     NUMBER,
    P_STAGE        VARCHAR,   -- BD.SCHEMA.STAGE (sans @)
    P_FICHIER      VARCHAR,   -- chemin relatif au stage
    P_TABLE_CIBLE  VARCHAR    -- BD.SCHEMA.TABLE (pour les logs)
)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    e_bloquant EXCEPTION (-20101, 'Fichier en erreur : voir LOG_CHARGEMENT_ERREUR');

    -- Règle
    v_format_regle      VARCHAR;
    v_sep               VARCHAR;
    v_encl              VARCHAR;
    v_encodage          VARCHAR;
    v_avec_entete       BOOLEAN;
    v_nb_ignore         INTEGER;
    v_feuille           VARCHAR;
    v_trim              BOOLEAN;
    v_valeurs_null      VARCHAR;
    v_sep_dec           VARCHAR;
    v_fmt_date          VARCHAR;
    v_fmt_ts            VARCHAR;
    v_mode              VARCHAR;
    v_typage            VARCHAR;
    v_accepte_vide      BOOLEAN;
    v_seuil_rejet       NUMBER(10,4);   -- % de lignes écartées toléré (défaut 5)
    v_config_ko         VARCHAR;   -- règle mal renseignée : liste des problèmes (NULL = règle correcte)

    -- Lecture
    v_ext               VARCHAR;
    v_format            VARCHAR;
    v_stage_lu          VARCHAR;
    v_fichier_lu        VARCHAR;
    v_chemin_source     VARCHAR;
    v_chemin_csv        VARCHAR;
    v_fichier_converti  VARCHAR;
    v_res_conv          VARIANT;
    v_k                 INTEGER;
    v_k_ok              BOOLEAN DEFAULT FALSE;
    v_ff                VARCHAR;
    v_cols              VARCHAR;
    v_def               VARCHAR;
    v_sel               VARCHAR;
    v_sql               VARCHAR;
    v_union             VARCHAR;
    v_qid_copy          VARCHAR;
    v_statut_copy       VARCHAR;
    v_lignes_lues       INTEGER DEFAULT 0;
    v_lignes_rejetees   INTEGER DEFAULT 0;
    v_premiere_erreur   VARCHAR;
    v_ligne_erreur      INTEGER;
    v_echec             BOOLEAN DEFAULT FALSE;
    v_err               VARCHAR;

    -- Compteurs
    v_nb_lignes_fichier INTEGER;
    v_nb_lignes_vides   INTEGER DEFAULT 0;
    v_nb_donnees        INTEGER DEFAULT 0;
    v_nb_col_fichier    INTEGER;
    v_nb_col_min        INTEGER;
    v_nb_col_table      INTEGER;
    v_nb_temp           INTEGER DEFAULT 0;
    v_n                 INTEGER;
    v_nb_erreurs        INTEGER DEFAULT 0;
    v_nb_avert          INTEGER DEFAULT 0;
    v_nb_mal_formees    INTEGER DEFAULT 0;   -- lignes au mauvais nombre de champs, écartées
    v_nb_invalides      INTEGER DEFAULT 0;   -- lignes avec une valeur incompatible avec la table, écartées
    v_nb_ecartees       INTEGER DEFAULT 0;   -- total des lignes non chargées (illisibles + mal formées + invalides)
    v_cond              VARCHAR;
    v_statut            VARCHAR;
    v_message           VARCHAR;
    v_message_avert     VARCHAR;

    -- Expressions de conversion (gabarits : {v} = valeur, {f} = fonction)
    v_filtre            VARCHAR;
    v_liste_null        VARCHAR;
    v_tpl_src           VARCHAR;
    v_tpl_num           VARCHAR;
    v_tpl_date          VARCHAR;
    v_tpl_ts            VARCHAR;
    v_ins_cols          VARCHAR;
    v_ins_vals          VARCHAR;
    v_tech_cols         VARCHAR;
    v_tech_vals         VARCHAR;
    v_nom_court         VARCHAR;
    v_max_pos           INTEGER;
    v_j                 INTEGER;
    v_item              VARCHAR;
    v_lit               VARCHAR;
BEGIN
    CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_ANOMALIES (
        NIVEAU VARCHAR, CODE_ANOMALIE VARCHAR, COLONNE VARCHAR, NB_LIGNES NUMBER,
        NUMERO_LIGNE NUMBER, EXEMPLE_VALEUR VARCHAR, MESSAGE VARCHAR);

    -- -----------------------------------------------------------------
    -- 1. Règle et format
    -- -----------------------------------------------------------------
    -- Colonnes de la règle + OPTIONS (JSON, clés lues sans tenir compte de la casse), valeurs par défaut
    -- appliquées ici. Les valeurs illisibles et les clés inconnues sont listées dans v_config_ko.
    SELECT UPPER(COALESCE(o.OPT:format::VARCHAR, 'AUTO')),
           IFF(UPPER(TRIM(r.SEPARATEUR)) IN ('TAB', '\\T'), CHR(9), COALESCE(NULLIF(r.SEPARATEUR, ''), ';')),
           IFF(o.OPT:delimiteur_texte IS NULL, '"', NULLIF(o.OPT:delimiteur_texte::VARCHAR, '')),
           COALESCE(NULLIF(o.OPT:encodage::VARCHAR, ''), 'UTF8'),
           COALESCE(r.LIGNE_ENTETE, 1) > 0,
           IFF(COALESCE(r.LIGNE_ENTETE, 1) > 0, COALESCE(r.LIGNE_ENTETE, 1),
               COALESCE(TRY_TO_NUMBER(o.OPT:lignes_a_ignorer::VARCHAR), 0)),
           NULLIF(TRIM(r.FEUILLE_XLSX), ''),
           COALESCE(TRY_TO_BOOLEAN(o.OPT:supprimer_espaces::VARCHAR), TRUE),
           COALESCE(o.OPT:valeurs_null::VARCHAR, ''),
           COALESCE(NULLIF(o.OPT:separateur_decimal::VARCHAR, ''), '.'),
           UPPER(COALESCE(NULLIF(o.OPT:format_date::VARCHAR, ''), 'AUTO')),
           UPPER(COALESCE(NULLIF(o.OPT:format_timestamp::VARCHAR, ''), 'AUTO')),
           UPPER(COALESCE(r.MODE_CHARGEMENT, 'OVERWRITE')),
           UPPER(COALESCE(NULLIF(o.OPT:typage_creation::VARCHAR, ''), 'VARCHAR')),
           COALESCE(TRY_TO_BOOLEAN(o.OPT:accepter_fichier_vide::VARCHAR), FALSE),
           COALESCE(TRY_TO_NUMBER(o.OPT:seuil_lignes_rejetees::VARCHAR, 10, 4), 5),   -- % des lignes de données, défaut 5 %
           -- Problèmes de configuration, séparés par ' ; ' (NULL si aucun)
           NULLIF(ARRAY_TO_STRING(ARRAY_CONSTRUCT_COMPACT(
               IFF(r.OPTIONS IS NOT NULL AND NOT IS_OBJECT(r.OPTIONS), 'OPTIONS doit etre un objet JSON {...}', NULL),
               IFF(o.INCONNUES IS NOT NULL, 'cle(s) OPTIONS inconnue(s) : ' || o.INCONNUES, NULL),
               IFF(COALESCE(r.LIGNE_ENTETE, 1) < 0, 'LIGNE_ENTETE doit etre >= 0', NULL),
               IFF(LENGTH(IFF(UPPER(TRIM(r.SEPARATEUR)) IN ('TAB', '\\T'), CHR(9), COALESCE(NULLIF(r.SEPARATEUR, ''), ';'))) <> 1,
                   'SEPARATEUR doit etre un seul caractere ou TAB', NULL),
               IFF(UPPER(COALESCE(r.MODE_CHARGEMENT, 'OVERWRITE')) NOT IN ('OVERWRITE', 'APPEND'),
                   'MODE_CHARGEMENT doit etre OVERWRITE ou APPEND', NULL),
               IFF(UPPER(COALESCE(o.OPT:format::VARCHAR, 'AUTO')) NOT IN ('AUTO', 'CSV', 'XLSX'),
                   'options.format doit etre AUTO, CSV ou XLSX', NULL),
               IFF(UPPER(COALESCE(NULLIF(o.OPT:typage_creation::VARCHAR, ''), 'VARCHAR')) NOT IN ('VARCHAR', 'INFERE'),
                   'options.typage_creation doit etre VARCHAR ou INFERE', NULL),
               IFF(COALESCE(NULLIF(o.OPT:separateur_decimal::VARCHAR, ''), '.') NOT IN ('.', ','),
                   'options.separateur_decimal doit etre . ou ,', NULL),
               IFF(LENGTH(COALESCE(o.OPT:delimiteur_texte::VARCHAR, '"')) > 1,
                   'options.delimiteur_texte doit etre un seul caractere ou vide', NULL),
               IFF(o.OPT:supprimer_espaces IS NOT NULL AND TRY_TO_BOOLEAN(o.OPT:supprimer_espaces::VARCHAR) IS NULL,
                   'options.supprimer_espaces doit etre true ou false', NULL),
               IFF(o.OPT:accepter_fichier_vide IS NOT NULL AND TRY_TO_BOOLEAN(o.OPT:accepter_fichier_vide::VARCHAR) IS NULL,
                   'options.accepter_fichier_vide doit etre true ou false', NULL),
               IFF(o.OPT:seuil_lignes_rejetees IS NOT NULL
                   AND COALESCE(TRY_TO_NUMBER(o.OPT:seuil_lignes_rejetees::VARCHAR, 10, 4) NOT BETWEEN 0 AND 100, TRUE),
                   'options.seuil_lignes_rejetees doit etre un pourcentage entre 0 et 100', NULL),
               IFF(o.OPT:lignes_a_ignorer IS NOT NULL AND TRY_TO_NUMBER(o.OPT:lignes_a_ignorer::VARCHAR) IS NULL,
                   'options.lignes_a_ignorer doit etre un nombre', NULL),
               IFF(o.OPT:lignes_a_ignorer IS NOT NULL AND COALESCE(r.LIGNE_ENTETE, 1) > 0,
                   'options.lignes_a_ignorer ne sert que sans en-tete (LIGNE_ENTETE = 0) : avec en-tete, LIGNE_ENTETE suffit', NULL)
           ), ' ; '), '')
      INTO :v_format_regle, :v_sep, :v_encl, :v_encodage, :v_avec_entete, :v_nb_ignore, :v_feuille,
           :v_trim, :v_valeurs_null, :v_sep_dec, :v_fmt_date, :v_fmt_ts, :v_mode, :v_typage,
           :v_accepte_vide, :v_seuil_rejet, :v_config_ko
      FROM ED_UPLOADS.META_CHARGEMENT_FICHIER r,
           (SELECT COALESCE(OBJECT_AGG(LOWER(f.KEY), f.VALUE), OBJECT_CONSTRUCT()) AS OPT,
                   NULLIF(LISTAGG(IFF(LOWER(f.KEY) IN ('encodage', 'delimiteur_texte', 'valeurs_null', 'separateur_decimal',
                                                'format_date', 'format_timestamp', 'supprimer_espaces', 'lignes_a_ignorer',
                                                'accepter_fichier_vide', 'seuil_lignes_rejetees', 'typage_creation', 'format'),
                               NULL, f.KEY), ', '), '') AS INCONNUES   -- LISTAGG sans ligne ou sans clé inconnue = '' et non NULL
              FROM ED_UPLOADS.META_CHARGEMENT_FICHIER r2,
                   LATERAL FLATTEN(INPUT => r2.OPTIONS) f
             WHERE r2.ID_REGLE = :P_ID_REGLE
               AND IS_OBJECT(r2.OPTIONS)) o
     WHERE r.ID_REGLE = :P_ID_REGLE;

    SELECT LOWER(REGEXP_SUBSTR(:P_FICHIER, '[.]([A-Za-z0-9]+)$', 1, 1, 'e', 1)),
           REGEXP_SUBSTR(:P_FICHIER, '[^/]+$')
      INTO :v_ext, :v_nom_court;
    v_format := CASE
                    WHEN (v_format_regle IN ('CSV', 'XLSX')) THEN v_format_regle
                    WHEN (v_ext IN ('xlsx', 'xlsm')) THEN 'XLSX'
                    WHEN (v_ext = 'xls') THEN 'XLS'
                    ELSE 'CSV'
                END;

    INSERT INTO ED_UPLOADS.LOG_CHARGEMENT_FICHIER
        (ID_EXECUTION, ID_REGLE, STAGE, NOM_FICHIER, FORMAT_FICHIER, TABLE_CIBLE, MODE_CHARGEMENT,
         STATUT, NB_ERREURS, NB_AVERTISSEMENTS, TABLE_CREEE, DT_DEBUT)
    SELECT :P_ID_EXECUTION, :P_ID_REGLE, :P_STAGE, :P_FICHIER, :v_format, :P_TABLE_CIBLE, :v_mode,
           'EN_COURS', 0, 0, FALSE, ED_UPLOADS.FN_CHGT_MAINTENANT();

    BEGIN
        IF (v_config_ko IS NOT NULL) THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, MESSAGE)
            SELECT 'ERREUR', 'CONFIG_INVALIDE', 'Regle ' || :P_ID_REGLE || ' de META_CHARGEMENT_FICHIER : ' || :v_config_ko;
            RAISE e_bloquant;
        END IF;
        IF (v_format = 'XLS') THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, MESSAGE)
            VALUES ('ERREUR', 'FORMAT_NON_SUPPORTE',
                    'Format XLS (Excel 97-2003) non pris en charge : enregistrer le fichier en XLSX ou CSV');
            RAISE e_bloquant;
        END IF;

        -- -------------------------------------------------------------
        -- 2. XLSX -> CSV
        -- -------------------------------------------------------------
        v_stage_lu   := P_STAGE;
        v_fichier_lu := P_FICHIER;
        IF (v_format = 'XLSX') THEN
            -- CSV écrit dans un sous-dossier temporaire du stage source, supprimé en fin d'appel
            -- par SP_CHARGER_FICHIERS (le rôle doit avoir le droit d'écrire sur ce stage)
            v_stage_lu      := P_STAGE;
            v_fichier_lu    := '_conversion_chgt/' || P_ID_EXECUTION || '/' || P_FICHIER || '.csv';
            v_chemin_source := '@' || P_STAGE || '/' || P_FICHIER;
            v_chemin_csv    := '@' || v_stage_lu || '/' || v_fichier_lu;
            BEGIN
                CALL ED_UPLOADS.SP_CHGT_CONVERTIR_XLSX_EN_CSV(:v_chemin_source, :v_chemin_csv, :v_feuille);
                SELECT $1 INTO :v_res_conv FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
            EXCEPTION
                WHEN OTHER THEN
                    v_echec := TRUE;
                    v_err   := SQLERRM;
            END;
            IF (v_echec) THEN
                INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, MESSAGE)
                SELECT 'ERREUR', 'CONVERSION_XLSX', 'Conversion XLSX -> CSV en echec : ' || :v_err;
                RAISE e_bloquant;
            END IF;
            v_fichier_converti := v_chemin_csv;
            -- format fixe du CSV produit par la conversion
            v_sep      := ',';
            v_encl     := '"';
            v_encodage := 'UTF8';
        END IF;

        -- -------------------------------------------------------------
        -- 3. Chargement brut : toutes les lignes (titres et en-tête compris), champs en texte.
        --    EMPTY_FIELD_AS_NULL = FALSE : champ vide = '', champ absent = NULL
        --    => le nombre de champs de chaque ligne reste mesurable.
        --    K colonnes lues ; si la colonne K est remplie, le fichier en a plus : on relit avec K x 4.
        -- -------------------------------------------------------------
        SELECT 'TYPE = CSV FIELD_DELIMITER = ' || ED_UPLOADS.FN_CHGT_LITTERAL(:v_sep)
            || ' FIELD_OPTIONALLY_ENCLOSED_BY = ' || IFF(:v_encl IS NULL, 'NONE', ED_UPLOADS.FN_CHGT_LITTERAL(:v_encl))
            || ' SKIP_HEADER = 0 EMPTY_FIELD_AS_NULL = FALSE NULL_IF = () ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE'
            || ' ESCAPE = NONE ESCAPE_UNENCLOSED_FIELD = NONE TRIM_SPACE = ' || IFF(:v_trim, 'TRUE', 'FALSE')
            || ' ENCODING = ' || ED_UPLOADS.FN_CHGT_LITTERAL(:v_encodage)
          INTO :v_ff;

        SELECT GREATEST(COALESCE(COUNT_IF(NOT TECHNIQUE), 0) + 20, 50) INTO :v_k
          FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE;
        v_k := COALESCE(v_k, 50);

        WHILE (NOT v_k_ok) DO
            -- Listes C1..Ck construites par une boucle (la version FLATTEN(ARRAY_GENERATE_RANGE(1, :v_k + 1))
            -- renvoyait une liste vide sur Snowflake : CREATE TABLE ... BOOLEAN, ) en erreur)
            v_cols := '';
            v_def  := '';
            v_sel  := '';
            FOR i IN 1 TO v_k DO
                v_cols := v_cols || IFF(i > 1, ', ', '') || 'C' || i;
                v_def  := v_def  || IFF(i > 1, ', ', '') || 'C' || i || ' VARCHAR';
                v_sel  := v_sel  || IFF(i > 1, ', ', '') || 't.$' || i;
            END FOR;

            v_sql := 'CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_BRUT '
                  || '(NUM_LIGNE NUMBER, NB_CHAMPS NUMBER, EST_VIDE BOOLEAN, EST_REJETEE BOOLEAN, ' || v_def || ')';
            EXECUTE IMMEDIATE :v_sql;

            SELECT 'COPY INTO ED_UPLOADS.TMP_CHGT_BRUT (NUM_LIGNE, ' || :v_cols || ') '
                || 'FROM (SELECT METADATA$FILE_ROW_NUMBER, ' || :v_sel || ' FROM @' || :v_stage_lu || ' t) '
                || 'FILES = (' || ED_UPLOADS.FN_CHGT_LITTERAL(:v_fichier_lu) || ') '
                || 'FILE_FORMAT = (' || :v_ff || ') ON_ERROR = CONTINUE FORCE = TRUE'
              INTO :v_sql;

            v_echec := FALSE;
            BEGIN
                EXECUTE IMMEDIATE :v_sql;
                v_qid_copy := LAST_QUERY_ID();
                SELECT "status", "rows_parsed", "errors_seen", "first_error", "first_error_line"
                  INTO :v_statut_copy, :v_lignes_lues, :v_lignes_rejetees, :v_premiere_erreur, :v_ligne_erreur
                  FROM TABLE(RESULT_SCAN(:v_qid_copy))
                 LIMIT 1;
            EXCEPTION
                WHEN OTHER THEN
                    v_echec := TRUE;
                    v_err   := SQLERRM;
            END;
            IF (v_echec) THEN
                INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, MESSAGE)
                SELECT 'ERREUR', 'LECTURE_FICHIER',
                       'Lecture du fichier impossible (absent du stage, vide ou format illisible) : ' || :v_err;
                RAISE e_bloquant;
            END IF;

            v_sql := 'SELECT COUNT(*) FROM ED_UPLOADS.TMP_CHGT_BRUT WHERE C' || v_k || ' IS NOT NULL';
            EXECUTE IMMEDIATE :v_sql;
            SELECT $1 INTO :v_n FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
            IF (v_n = 0) THEN
                v_k_ok := TRUE;
            ELSEIF (v_k >= 3200) THEN
                INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, MESSAGE)
                SELECT 'ERREUR', 'TROP_DE_COLONNES', 'Plus de ' || :v_k || ' champs sur une ligne : separateur probablement errone';
                RAISE e_bloquant;
            ELSE
                v_k := v_k * 4;
            END IF;
        END WHILE;

        v_sql := 'UPDATE ED_UPLOADS.TMP_CHGT_BRUT SET NB_CHAMPS = ARRAY_SIZE(ARRAY_CONSTRUCT_COMPACT(' || v_cols || ')), '
              || 'EST_VIDE = (ARRAY_TO_STRING(ARRAY_CONSTRUCT_COMPACT(' || v_cols || '), '''') = ''''), '
              || 'EST_REJETEE = FALSE';
        EXECUTE IMMEDIATE :v_sql;

        -- -------------------------------------------------------------
        -- 4. Contrôles de lecture
        -- -------------------------------------------------------------
        v_nb_lignes_fichier := GREATEST(COALESCE(v_lignes_lues, 0) - v_nb_ignore, 0);
        SELECT COUNT_IF(NUM_LIGNE > :v_nb_ignore AND EST_VIDE),
               COUNT_IF(NUM_LIGNE > :v_nb_ignore AND NOT EST_VIDE)
          INTO :v_nb_lignes_vides, :v_nb_donnees
          FROM ED_UPLOADS.TMP_CHGT_BRUT;
        -- Lignes de données retenues : les lignes écartées (EST_REJETEE) sortent du filtre au fil des contrôles
        v_filtre := 'b.NUM_LIGNE > ' || v_nb_ignore || ' AND NOT b.EST_VIDE AND NOT b.EST_REJETEE';

        IF (v_lignes_rejetees > 0) THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES
                (NIVEAU, CODE_ANOMALIE, NB_LIGNES, NUMERO_LIGNE, MESSAGE)
            SELECT 'AVERTISSEMENT', 'LIGNES_REJETEES',
                   :v_lignes_rejetees, :v_ligne_erreur,
                   'Lignes illisibles, ecartees (non chargees). Premiere erreur : ' || COALESCE(:v_premiere_erreur, '');
        END IF;

        IF (v_avec_entete) THEN
            SELECT COUNT(*) INTO :v_n FROM ED_UPLOADS.TMP_CHGT_BRUT WHERE NUM_LIGNE = :v_nb_ignore;
            IF (v_n = 0) THEN
                INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, NUMERO_LIGNE, MESSAGE)
                SELECT 'ERREUR', 'ENTETE_ABSENTE', :v_nb_ignore,
                       'Ligne d''en-tete ' || :v_nb_ignore || ' absente : fichier vide ou plus court que LIGNE_ENTETE';
                RAISE e_bloquant;
            END IF;
        END IF;

        IF (v_nb_donnees = 0 AND COALESCE(v_lignes_rejetees, 0) > 0) THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, NB_LIGNES, MESSAGE)
            SELECT 'ERREUR', 'TOUTES_LIGNES_ECARTEES', :v_lignes_rejetees,
                   'Aucune ligne lisible : toutes les lignes sont ecartees, fichier refuse pour ne pas vider la table';
            RAISE e_bloquant;
        END IF;

        IF (v_nb_donnees = 0) THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, NB_LIGNES, MESSAGE)
            SELECT IFF(:v_accepte_vide, 'AVERTISSEMENT', 'ERREUR'), 'FICHIER_VIDE', 0,
                   IFF(:v_accepte_vide,
                       'Aucune ligne de donnees : fichier accepte (options.accepter_fichier_vide = true)',
                       'Aucune ligne de donnees : fichier refuse pour ne pas vider la table (options.accepter_fichier_vide = false)');
            IF (NOT v_accepte_vide) THEN
                RAISE e_bloquant;
            END IF;
        END IF;

        IF (v_nb_lignes_vides > 0) THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, NB_LIGNES, NUMERO_LIGNE, MESSAGE)
            SELECT 'AVERTISSEMENT', 'LIGNES_VIDES', COUNT(*), MIN(NUM_LIGNE), 'Lignes sans aucune valeur, non chargees'
              FROM ED_UPLOADS.TMP_CHGT_BRUT
             WHERE NUM_LIGNE > :v_nb_ignore AND EST_VIDE;
        END IF;

        -- -------------------------------------------------------------
        -- 5. Colonnes du fichier
        --    Avec en-tête : noms lus sur la ligne LIGNE_ENTETE, normalisés.
        --    Sans en-tête : positions 1..N, N = nombre de champs le plus fréquent.
        -- -------------------------------------------------------------
        IF (v_avec_entete) THEN
            v_sql := 'CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER AS '
                  || 'SELECT f.INDEX + 1 AS POS_FICHIER, f.VALUE::VARCHAR AS NOM_BRUT, '
                  || 'ED_UPLOADS.FN_CHGT_NORMALISER_NOM(f.VALUE::VARCHAR) AS NOM_NORMALISE '
                  || 'FROM ED_UPLOADS.TMP_CHGT_BRUT b, LATERAL FLATTEN(INPUT => ARRAY_CONSTRUCT_COMPACT(' || v_cols || ')) f '
                  || 'WHERE b.NUM_LIGNE = ' || v_nb_ignore;
            EXECUTE IMMEDIATE :v_sql;
            SELECT COUNT(*), MAX(IFF(NOM_NORMALISE IS NOT NULL, POS_FICHIER, NULL))
              INTO :v_nb_col_fichier, :v_nb_col_min
              FROM ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER;
            IF (v_nb_col_min IS NULL) THEN
                INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, NUMERO_LIGNE, MESSAGE)
                SELECT 'ERREUR', 'ENTETE_ABSENTE', :v_nb_ignore, 'La ligne d''en-tete ne contient aucun nom de colonne';
                RAISE e_bloquant;
            END IF;
        ELSE
            SELECT MODE(NB_CHAMPS) INTO :v_nb_col_fichier
              FROM ED_UPLOADS.TMP_CHGT_BRUT
             WHERE NUM_LIGNE > :v_nb_ignore AND NOT EST_VIDE;
            v_nb_col_fichier := COALESCE(v_nb_col_fichier, 0);
            v_nb_col_min     := v_nb_col_fichier;
            -- Colonnes COL_001..COL_N construites par une boucle (pas de FLATTEN(ARRAY_GENERATE_RANGE(1, :n)),
            -- qui a renvoyé une liste vide sur Snowflake pour les colonnes C1..Ck)
            CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER
                (POS_FICHIER NUMBER, NOM_BRUT VARCHAR, NOM_NORMALISE VARCHAR);
            IF (v_nb_col_fichier > 0) THEN
                v_sql := '';
                FOR i IN 1 TO v_nb_col_fichier DO
                    v_sql := v_sql || IFF(i > 1, ', ', '') || '(' || i || ', NULL, ''COL_' || LPAD(i, 3, '0') || ''')';
                END FOR;
                v_sql := 'INSERT INTO ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER (POS_FICHIER, NOM_BRUT, NOM_NORMALISE) VALUES ' || v_sql;
                EXECUTE IMMEDIATE :v_sql;
            END IF;
        END IF;

        -- Noms en double dans l'en-tête
        INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, COLONNE, NUMERO_LIGNE, EXEMPLE_VALEUR, MESSAGE)
        SELECT 'ERREUR', 'ENTETE_DOUBLON', NOM_NORMALISE, :v_nb_ignore, LISTAGG(NOM_BRUT, ' | '),
               'Colonne presente ' || COUNT(*) || ' fois dans l''en-tete (positions ' || LISTAGG(POS_FICHIER, ', ') || ')'
          FROM ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER
         WHERE NOM_NORMALISE IS NOT NULL
         GROUP BY NOM_NORMALISE
        HAVING COUNT(*) > 1;

        -- Colonnes sans nom en fin d'en-tête (séparateur final) : ignorées, avertissement si elles ont des données
        SELECT LISTAGG(
                   'SELECT ''AVERTISSEMENT'', ''COLONNE_SANS_NOM'', ''position ' || POS_FICHIER || ''', COUNT(*), MIN(b.NUM_LIGNE), '
                || 'LEFT(MIN(b.C' || POS_FICHIER || '), 200), ''Colonne sans nom dans l''''en-tete : valeurs ignorees'' '
                || 'FROM ED_UPLOADS.TMP_CHGT_BRUT b WHERE ' || :v_filtre
                || ' AND NULLIF(b.C' || POS_FICHIER || ', '''') IS NOT NULL HAVING COUNT(*) > 0', ' UNION ALL ')
          INTO :v_union
          FROM ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER
         WHERE NOM_NORMALISE IS NULL AND :v_avec_entete;
        v_union := NULLIF(v_union, '');   -- LISTAGG sans ligne renvoie '' et non NULL
        IF (v_union IS NOT NULL) THEN
            v_sql := 'INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES '
                  || '(NIVEAU, CODE_ANOMALIE, COLONNE, NB_LIGNES, NUMERO_LIGNE, EXEMPLE_VALEUR, MESSAGE) ' || v_union;
            EXECUTE IMMEDIATE :v_sql;
        END IF;

        -- Lignes dont le nombre de champs ne correspond pas à l'en-tête (décalage de colonnes) :
        -- écartées, le reste du fichier est chargé (avertissement)
        IF (v_nb_donnees > 0) THEN
            UPDATE ED_UPLOADS.TMP_CHGT_BRUT
               SET EST_REJETEE = TRUE
             WHERE NUM_LIGNE > :v_nb_ignore AND NOT EST_VIDE
               AND NB_CHAMPS NOT BETWEEN :v_nb_col_min AND :v_nb_col_fichier;
            SELECT COUNT_IF(EST_REJETEE) INTO :v_nb_mal_formees FROM ED_UPLOADS.TMP_CHGT_BRUT;
            v_nb_mal_formees := COALESCE(v_nb_mal_formees, 0);
            IF (v_nb_mal_formees > 0) THEN
                INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, NB_LIGNES, NUMERO_LIGNE, EXEMPLE_VALEUR, MESSAGE)
                SELECT 'AVERTISSEMENT', 'LIGNES_MAL_FORMEES', COUNT(*), MIN(NUM_LIGNE), 'nb champs = ' || MIN(NB_CHAMPS) || ' a ' || MAX(NB_CHAMPS),
                       'Lignes ecartees : nombre de champs different de l''en-tete (' || :v_nb_col_fichier || ' attendus)'
                  FROM ED_UPLOADS.TMP_CHGT_BRUT
                 WHERE EST_REJETEE;
            END IF;
        END IF;

        SELECT COUNT_IF(NIVEAU = 'ERREUR') INTO :v_n FROM ED_UPLOADS.TMP_CHGT_ANOMALIES;
        IF (v_n > 0) THEN
            RAISE e_bloquant;
        END IF;

        -- -------------------------------------------------------------
        -- Gabarits de conversion texte -> type
        -- -------------------------------------------------------------
        -- Valeurs lues comme NULL (options.valeurs_null, séparées par |) -> 'v1', 'v2'...
        -- Boucle plutôt que SPLIT_TO_TABLE(:variable), même piège que pour les colonnes C1..Ck.
        v_liste_null := '';
        SELECT ARRAY_SIZE(SPLIT(:v_valeurs_null, '|')) INTO :v_n;
        v_n := COALESCE(v_n, 0);
        FOR i IN 1 TO v_n DO
            v_j := i - 1;
            SELECT TRIM(GET(SPLIT(:v_valeurs_null, '|'), :v_j)::VARCHAR) INTO :v_item;
            IF (COALESCE(v_item, '') <> '') THEN
                SELECT ED_UPLOADS.FN_CHGT_LITTERAL(:v_item) INTO :v_lit;
                v_liste_null := v_liste_null || IFF(v_liste_null = '', '', ', ') || v_lit;
            END IF;
        END FOR;

        v_tpl_src := IFF(v_liste_null = '',
                         'NULLIF({v}, '''')',
                         'IFF({v} IN (' || v_liste_null || '), NULL, NULLIF({v}, ''''))');
        v_tpl_num := IFF(v_sep_dec = ',',
                         'REPLACE(REPLACE(REPLACE({v}, '' '', ''''), CHR(160), ''''), '','', ''.'')',
                         'REPLACE(REPLACE({v}, '' '', ''''), CHR(160), '''')');
        -- Format AUTO : une valeur composée uniquement de chiffres n'est pas prise pour une date
        -- (Snowflake la lirait comme un nombre de secondes depuis 1970).
        SELECT CASE
                   WHEN :v_fmt_date = 'AUTO'
                       THEN 'IFF(REGEXP_LIKE({v}, ''[0-9]+''), NULL, TRY_TO_DATE({v}))'
                   WHEN :v_format = 'XLSX'
                       THEN 'COALESCE(TRY_TO_DATE({v}, ' || ED_UPLOADS.FN_CHGT_LITTERAL(:v_fmt_date)
                         || '), IFF(REGEXP_LIKE({v}, ''[0-9]+''), NULL, TRY_TO_DATE({v})))'
                   ELSE 'TRY_TO_DATE({v}, ' || ED_UPLOADS.FN_CHGT_LITTERAL(:v_fmt_date) || ')'
               END,
               CASE
                   WHEN :v_fmt_ts = 'AUTO'
                       THEN 'IFF(REGEXP_LIKE({v}, ''[0-9]+''), NULL, {f}({v}))'
                   WHEN :v_format = 'XLSX'
                       THEN 'COALESCE({f}({v}, ' || ED_UPLOADS.FN_CHGT_LITTERAL(:v_fmt_ts)
                         || '), IFF(REGEXP_LIKE({v}, ''[0-9]+''), NULL, {f}({v})))'
                   ELSE '{f}({v}, ' || ED_UPLOADS.FN_CHGT_LITTERAL(:v_fmt_ts) || ')'
               END
          INTO :v_tpl_date, :v_tpl_ts;

        -- -------------------------------------------------------------
        -- 6. Table finale absente (aucune structure connue) : structure définie par ce fichier
        --    Noms : en-tête normalisé (ou COL_001...). Types : VARCHAR, ou déduits (options.typage_creation = INFERE).
        -- -------------------------------------------------------------
        SELECT COUNT(*) INTO :v_n FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE;
        IF (v_n = 0) THEN
            CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_INFERENCE
                (POS NUMBER, TYPE_BASE VARCHAR, TYPE_SQL VARCHAR, ECH NUMBER);

            v_union := NULL;
            IF (v_typage = 'INFERE' AND v_nb_donnees > 0) THEN
                SELECT LISTAGG(
                           'SELECT ' || POS_FICHIER || ' AS POS, COUNT(s) AS NB, '
                        || 'COUNT_IF(REGEXP_LIKE(n, ''-?[0-9]{1,18}'') AND NOT REGEXP_LIKE(n, ''-?0[0-9].*'')) AS NB_ENT, '
                        || 'COUNT_IF(REGEXP_LIKE(n, ''-?[0-9]{1,25}[.][0-9]{1,12}'') AND NOT REGEXP_LIKE(n, ''-?0[0-9].*'')) AS NB_DEC, '
                        || 'MAX(LENGTH(REGEXP_SUBSTR(n, ''[.]([0-9]+)$'', 1, 1, ''e'', 1))) AS ECH, '
                        || 'COUNT_IF(NOT CONTAINS(s, '':'') AND d IS NOT NULL) AS NB_DATE, '
                        || 'COUNT_IF(t IS NOT NULL) AS NB_TS, '
                        || 'COUNT_IF(UPPER(s) IN (''TRUE'', ''FALSE'')) AS NB_BOOL '
                        || 'FROM (SELECT x.s, ' || REPLACE(:v_tpl_num, '{v}', 'x.s') || ' AS n, '
                        || REPLACE(:v_tpl_date, '{v}', 'x.s') || ' AS d, '
                        || REPLACE(REPLACE(:v_tpl_ts, '{v}', 'x.s'), '{f}', 'TRY_TO_TIMESTAMP_NTZ') || ' AS t '
                        || 'FROM (SELECT ' || REPLACE(:v_tpl_src, '{v}', 'b.C' || POS_FICHIER) || ' AS s '
                        || 'FROM ED_UPLOADS.TMP_CHGT_BRUT b WHERE ' || :v_filtre || ') x)',
                           ' UNION ALL ')
                  INTO :v_union
                  FROM ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER
                 WHERE (NOM_NORMALISE IS NOT NULL) AND POS_FICHIER <= :v_nb_col_min;
                v_union := NULLIF(v_union, '');   -- LISTAGG sans ligne renvoie '' et non NULL
            END IF;

            IF (v_typage = 'INFERE' AND v_nb_donnees > 0 AND v_union IS NOT NULL) THEN
                v_sql := 'INSERT INTO ED_UPLOADS.TMP_CHGT_INFERENCE (POS, TYPE_BASE, TYPE_SQL, ECH) '
                      || 'SELECT POS, '
                      || 'CASE WHEN NB = 0 THEN ''TEXT'' WHEN NB_ENT + NB_DEC = NB THEN ''NUMBER'' WHEN NB_DATE = NB THEN ''DATE'' '
                      || 'WHEN NB_TS = NB THEN ''TIMESTAMP_NTZ'' WHEN NB_BOOL = NB THEN ''BOOLEAN'' ELSE ''TEXT'' END, '
                      || 'CASE WHEN NB = 0 THEN ''VARCHAR'' WHEN NB_ENT = NB THEN ''NUMBER(38,0)'' '
                      || 'WHEN NB_ENT + NB_DEC = NB THEN ''NUMBER(38,'' || LEAST(COALESCE(ECH, 0), 12) || '')'' '
                      || 'WHEN NB_DATE = NB THEN ''DATE'' WHEN NB_TS = NB THEN ''TIMESTAMP_NTZ(9)'' '
                      || 'WHEN NB_BOOL = NB THEN ''BOOLEAN'' ELSE ''VARCHAR'' END, '
                      || 'IFF(NB_ENT = NB, 0, LEAST(COALESCE(ECH, 0), 12)) '
                      || 'FROM (' || v_union || ')';
                EXECUTE IMMEDIATE :v_sql;
            END IF;

            INSERT INTO ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE
                (POSITION, NOM_COLONNE, NOM_NORMALISE, TYPE_BASE, TYPE_SQL, LONGUEUR_MAX, NUM_PRECISION, NUM_SCALE,
                 NULLABLE, OBLIGATOIRE, TECHNIQUE, ALIMENTEE)
            SELECT ROW_NUMBER() OVER (ORDER BY f.POS_FICHIER), f.NOM_NORMALISE, f.NOM_NORMALISE,
                   COALESCE(i.TYPE_BASE, 'TEXT'), COALESCE(i.TYPE_SQL, 'VARCHAR'), NULL,
                   IFF(i.TYPE_BASE = 'NUMBER', 38, NULL), IFF(i.TYPE_BASE = 'NUMBER', i.ECH, NULL),
                   TRUE, TRUE, FALSE, FALSE
              FROM ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER f
              LEFT JOIN ED_UPLOADS.TMP_CHGT_INFERENCE i ON i.POS = f.POS_FICHIER
             WHERE f.NOM_NORMALISE IS NOT NULL
               AND f.POS_FICHIER <= :v_nb_col_min
               AND f.NOM_NORMALISE NOT IN ('NOM_FICHIER', 'NUM_LIGNE_FICHIER', 'ID_EXECUTION', 'DT_INSERT');

            SELECT COALESCE(MAX(POSITION), 0) INTO :v_max_pos FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE;
            IF (v_max_pos = 0) THEN
                INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, MESSAGE)
                VALUES ('ERREUR', 'STRUCTURE_INDETERMINEE', 'Table absente et aucune colonne lisible dans le fichier pour la creer');
                RAISE e_bloquant;
            END IF;

            -- Table créée : seulement les colonnes du fichier, pas de colonnes techniques
            -- (NOM_FICHIER, NUM_LIGNE_FICHIER, ID_EXECUTION, DT_INSERT restent remplies si une table existante les a)

            SELECT LISTAGG('"' || REPLACE(NOM_COLONNE, '"', '""') || '" ' || TYPE_SQL, ', ') WITHIN GROUP (ORDER BY POSITION)
              INTO :v_def
              FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE;
            v_sql := 'CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_CIBLE (' || v_def || ')';
            EXECUTE IMMEDIATE :v_sql;

            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, MESSAGE)
            SELECT 'INFO', 'STRUCTURE_DEFINIE',
                   'Table absente : structure definie a partir de ce fichier (' || COUNT_IF(NOT TECHNIQUE)
                   || ' colonnes, typage ' || :v_typage || ')'
              FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE;
        END IF;

        SELECT COUNT_IF(NOT TECHNIQUE) INTO :v_nb_col_table FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE;

        -- -------------------------------------------------------------
        -- 5 bis. Correspondance colonnes table <-> colonnes fichier
        --    Avec en-tête : par nom normalisé. Sans en-tête : par position.
        -- -------------------------------------------------------------
        CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_MAPPING AS
            SELECT c.POSITION AS POSITION_CIBLE, c.NOM_COLONNE, c.TYPE_BASE, c.TYPE_SQL, c.LONGUEUR_MAX,
                   c.NUM_PRECISION, c.NUM_SCALE, c.NULLABLE, f.POS_FICHIER,
                   NULL::VARCHAR AS EXPR_SRC, NULL::VARCHAR AS EXPR_CONV
              FROM (SELECT *, ROW_NUMBER() OVER (ORDER BY POSITION) AS RANG
                      FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE
                     WHERE NOT TECHNIQUE) c
              JOIN ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER f
                ON IFF(:v_avec_entete, f.NOM_NORMALISE = c.NOM_NORMALISE, f.POS_FICHIER = c.RANG)
             WHERE f.POS_FICHIER <= :v_nb_col_fichier;

        -- Colonnes de la table absentes du fichier
        INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, COLONNE, MESSAGE)
        SELECT IFF(c.OBLIGATOIRE, 'ERREUR', 'INFO'),
               IFF(c.OBLIGATOIRE, 'COLONNE_MANQUANTE', 'COLONNE_OPTIONNELLE_ABSENTE'),
               c.NOM_COLONNE,
               IFF(c.OBLIGATOIRE,
                   IFF(:v_avec_entete, 'Colonne de la table absente de l''en-tete du fichier',
                       'Le fichier a moins de champs que la table n''a de colonnes'),
                   'Colonne avec valeur par defaut ou identite, absente du fichier : non alimentee')
          FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE c
         WHERE NOT c.TECHNIQUE
           AND NOT EXISTS (SELECT 1 FROM ED_UPLOADS.TMP_CHGT_MAPPING m WHERE m.NOM_COLONNE = c.NOM_COLONNE);

        -- Colonnes du fichier absentes de la table
        INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, COLONNE, MESSAGE)
        SELECT 'AVERTISSEMENT', 'COLONNE_EN_PLUS',
               COALESCE(f.NOM_BRUT, 'position ' || f.POS_FICHIER),
               'Colonne du fichier absente de la table : ignoree au chargement'
          FROM ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER f
         WHERE f.NOM_NORMALISE IS NOT NULL
           AND f.POS_FICHIER <= :v_nb_col_min
           AND NOT EXISTS (SELECT 1 FROM ED_UPLOADS.TMP_CHGT_MAPPING m WHERE m.POS_FICHIER = f.POS_FICHIER);

        -- Ordre des colonnes communes différent de celui de la table (structure changée)
        IF (v_avec_entete) THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, COLONNE, NB_LIGNES, NUMERO_LIGNE, MESSAGE)
            SELECT 'ERREUR', 'ORDRE_COLONNES_CHANGE',
                   LISTAGG(NOM_COLONNE, ', ') WITHIN GROUP (ORDER BY POS_FICHIER), NULL, :v_nb_ignore,
                   'Colonnes dans un autre ordre que la table (ordre du fichier indique dans COLONNE)'
              FROM (SELECT NOM_COLONNE, POS_FICHIER,
                           RANK() OVER (ORDER BY POS_FICHIER)    AS RANG_FICHIER,
                           RANK() OVER (ORDER BY POSITION_CIBLE) AS RANG_TABLE
                      FROM ED_UPLOADS.TMP_CHGT_MAPPING)
             WHERE RANG_FICHIER <> RANG_TABLE
            HAVING COUNT(*) > 0;
        END IF;

        SELECT COUNT(*) INTO :v_n FROM ED_UPLOADS.TMP_CHGT_MAPPING;
        IF (v_n = 0) THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, MESSAGE)
            VALUES ('ERREUR', 'AUCUNE_COLONNE_COMMUNE', 'Aucune colonne du fichier ne correspond a la table');
        END IF;

        SELECT COUNT_IF(NIVEAU = 'ERREUR') INTO :v_n FROM ED_UPLOADS.TMP_CHGT_ANOMALIES;
        IF (v_n > 0) THEN
            RAISE e_bloquant;
        END IF;

        -- -------------------------------------------------------------
        -- 7. Contrôles de données, en un seul passage sur le fichier :
        --    valeur non convertible dans le type de la colonne (type changé), longueur dépassée,
        --    NULL dans une colonne NOT NULL.
        -- -------------------------------------------------------------
        UPDATE ED_UPLOADS.TMP_CHGT_MAPPING
           SET EXPR_SRC = REPLACE(:v_tpl_src, '{v}', 'b.C' || POS_FICHIER);

        UPDATE ED_UPLOADS.TMP_CHGT_MAPPING
           SET EXPR_CONV = CASE TYPE_BASE
               WHEN 'TEXT'          THEN EXPR_SRC
               WHEN 'NUMBER'        THEN 'TRY_TO_NUMBER(' || REPLACE(:v_tpl_num, '{v}', EXPR_SRC) || ', '
                                         || COALESCE(NUM_PRECISION, 38) || ', ' || COALESCE(NUM_SCALE, 0) || ')'
               WHEN 'FLOAT'         THEN 'TRY_TO_DOUBLE(' || REPLACE(:v_tpl_num, '{v}', EXPR_SRC) || ')'
               WHEN 'DATE'          THEN REPLACE(:v_tpl_date, '{v}', EXPR_SRC)
               WHEN 'TIMESTAMP_NTZ' THEN REPLACE(REPLACE(:v_tpl_ts, '{v}', EXPR_SRC), '{f}', 'TRY_TO_TIMESTAMP_NTZ')
               WHEN 'TIMESTAMP_LTZ' THEN REPLACE(REPLACE(:v_tpl_ts, '{v}', EXPR_SRC), '{f}', 'TRY_TO_TIMESTAMP_LTZ')
               WHEN 'TIMESTAMP_TZ'  THEN REPLACE(REPLACE(:v_tpl_ts, '{v}', EXPR_SRC), '{f}', 'TRY_TO_TIMESTAMP_TZ')
               WHEN 'TIME'          THEN 'TRY_TO_TIME(' || EXPR_SRC || ')'
               WHEN 'BOOLEAN'       THEN 'TRY_TO_BOOLEAN(' || EXPR_SRC || ')'
               WHEN 'VARIANT'       THEN 'TRY_PARSE_JSON(' || EXPR_SRC || ')'
               WHEN 'OBJECT'        THEN 'IFF(IS_OBJECT(TRY_PARSE_JSON(' || EXPR_SRC || ')), TRY_PARSE_JSON(' || EXPR_SRC || ')::OBJECT, NULL)'
               WHEN 'ARRAY'         THEN 'IFF(IS_ARRAY(TRY_PARSE_JSON(' || EXPR_SRC || ')), TRY_PARSE_JSON(' || EXPR_SRC || ')::ARRAY, NULL)'
               WHEN 'BINARY'        THEN 'TRY_TO_BINARY(' || EXPR_SRC || ', ''HEX'')'
               ELSE 'TRY_CAST(' || EXPR_SRC || ' AS ' || TYPE_SQL || ')'
           END;

        SELECT LISTAGG(CONTROLE, ', ')
          INTO :v_union
          FROM (
                SELECT 'OBJECT_CONSTRUCT(''code'', ''TYPE_INCOMPATIBLE'', ''col'', ' || ED_UPLOADS.FN_CHGT_LITTERAL(NOM_COLONNE)
                    || ', ''msg'', ' || ED_UPLOADS.FN_CHGT_LITTERAL('Valeurs non convertibles en ' || TYPE_SQL || ' (type de la colonne)')
                    || ', ''nb'', COUNT_IF((' || EXPR_SRC || ') IS NOT NULL AND (' || EXPR_CONV || ') IS NULL)'
                    || ', ''ligne'', MIN(IFF((' || EXPR_SRC || ') IS NOT NULL AND (' || EXPR_CONV || ') IS NULL, b.NUM_LIGNE, NULL))'
                    || ', ''ex'', LEFT(MIN(IFF((' || EXPR_SRC || ') IS NOT NULL AND (' || EXPR_CONV || ') IS NULL, ' || EXPR_SRC || ', NULL)), 200))' AS CONTROLE
                  FROM ED_UPLOADS.TMP_CHGT_MAPPING
                 WHERE TYPE_BASE <> 'TEXT'
                UNION ALL
                SELECT 'OBJECT_CONSTRUCT(''code'', ''DECIMALES_EN_TROP'', ''col'', ' || ED_UPLOADS.FN_CHGT_LITTERAL(NOM_COLONNE)
                    || ', ''msg'', ' || ED_UPLOADS.FN_CHGT_LITTERAL('Valeurs avec plus de ' || COALESCE(NUM_SCALE, 0)
                                                                              || ' decimale(s) : elles seraient arrondies (' || TYPE_SQL || ')')
                    || ', ''nb'', COUNT_IF(LENGTH(REGEXP_SUBSTR(' || REPLACE(:v_tpl_num, '{v}', EXPR_SRC)
                    || ', ''[.]([0-9]*[1-9])0*$'', 1, 1, ''e'', 1)) > ' || COALESCE(NUM_SCALE, 0) || ')'
                    || ', ''ligne'', MIN(IFF(LENGTH(REGEXP_SUBSTR(' || REPLACE(:v_tpl_num, '{v}', EXPR_SRC)
                    || ', ''[.]([0-9]*[1-9])0*$'', 1, 1, ''e'', 1)) > ' || COALESCE(NUM_SCALE, 0) || ', b.NUM_LIGNE, NULL))'
                    || ', ''ex'', LEFT(MIN(IFF(LENGTH(REGEXP_SUBSTR(' || REPLACE(:v_tpl_num, '{v}', EXPR_SRC)
                    || ', ''[.]([0-9]*[1-9])0*$'', 1, 1, ''e'', 1)) > ' || COALESCE(NUM_SCALE, 0) || ', ' || EXPR_SRC || ', NULL)), 200))'
                  FROM ED_UPLOADS.TMP_CHGT_MAPPING
                 WHERE TYPE_BASE = 'NUMBER'
                UNION ALL
                SELECT 'OBJECT_CONSTRUCT(''code'', ''LONGUEUR_DEPASSEE'', ''col'', ' || ED_UPLOADS.FN_CHGT_LITTERAL(NOM_COLONNE)
                    || ', ''msg'', ' || ED_UPLOADS.FN_CHGT_LITTERAL('Valeurs plus longues que ' || LONGUEUR_MAX || ' caracteres')
                    || ', ''nb'', COUNT_IF(LENGTH(' || EXPR_SRC || ') > ' || LONGUEUR_MAX || ')'
                    || ', ''ligne'', MIN(IFF(LENGTH(' || EXPR_SRC || ') > ' || LONGUEUR_MAX || ', b.NUM_LIGNE, NULL))'
                    || ', ''ex'', LEFT(MIN(IFF(LENGTH(' || EXPR_SRC || ') > ' || LONGUEUR_MAX || ', ' || EXPR_SRC || ', NULL)), 200))'
                  FROM ED_UPLOADS.TMP_CHGT_MAPPING
                 WHERE TYPE_BASE = 'TEXT' AND LONGUEUR_MAX IS NOT NULL AND LONGUEUR_MAX < 16777216
                UNION ALL
                SELECT 'OBJECT_CONSTRUCT(''code'', ''VALEUR_NULLE_INTERDITE'', ''col'', ' || ED_UPLOADS.FN_CHGT_LITTERAL(NOM_COLONNE)
                    || ', ''msg'', ''Valeur vide dans une colonne NOT NULL'''
                    || ', ''nb'', COUNT_IF((' || EXPR_SRC || ') IS NULL)'
                    || ', ''ligne'', MIN(IFF((' || EXPR_SRC || ') IS NULL, b.NUM_LIGNE, NULL)))'
                  FROM ED_UPLOADS.TMP_CHGT_MAPPING
                 WHERE NOT NULLABLE
               );

        v_union := NULLIF(v_union, '');   -- LISTAGG sans ligne renvoie '' et non NULL
        IF (v_union IS NOT NULL AND v_nb_donnees > 0) THEN
            v_sql := 'INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES '
                  || '(NIVEAU, CODE_ANOMALIE, COLONNE, NB_LIGNES, NUMERO_LIGNE, EXEMPLE_VALEUR, MESSAGE) '
                  || 'SELECT ''AVERTISSEMENT'', a.VALUE:code::VARCHAR, a.VALUE:col::VARCHAR, a.VALUE:nb::NUMBER, '
                  || 'a.VALUE:ligne::NUMBER, a.VALUE:ex::VARCHAR, ''Lignes ecartees : '' || a.VALUE:msg::VARCHAR '
                  || 'FROM (SELECT ARRAY_CONSTRUCT(' || v_union || ') AS CONTROLES '
                  || 'FROM ED_UPLOADS.TMP_CHGT_BRUT b WHERE ' || v_filtre || ') s, '
                  || 'LATERAL FLATTEN(INPUT => s.CONTROLES) a WHERE a.VALUE:nb::NUMBER > 0';
            EXECUTE IMMEDIATE :v_sql;
        END IF;

        -- Lignes en défaut écartées : le reste du fichier est chargé (avertissements ci-dessus)
        SELECT LISTAGG(COND, ' OR ')
          INTO :v_cond
          FROM (
                SELECT '((' || EXPR_SRC || ') IS NOT NULL AND (' || EXPR_CONV || ') IS NULL)' AS COND
                  FROM ED_UPLOADS.TMP_CHGT_MAPPING
                 WHERE TYPE_BASE <> 'TEXT'
                UNION ALL
                SELECT '(LENGTH(REGEXP_SUBSTR(' || REPLACE(:v_tpl_num, '{v}', EXPR_SRC)
                    || ', ''[.]([0-9]*[1-9])0*$'', 1, 1, ''e'', 1)) > ' || COALESCE(NUM_SCALE, 0) || ')'
                  FROM ED_UPLOADS.TMP_CHGT_MAPPING
                 WHERE TYPE_BASE = 'NUMBER'
                UNION ALL
                SELECT '(LENGTH(' || EXPR_SRC || ') > ' || LONGUEUR_MAX || ')'
                  FROM ED_UPLOADS.TMP_CHGT_MAPPING
                 WHERE TYPE_BASE = 'TEXT' AND LONGUEUR_MAX IS NOT NULL AND LONGUEUR_MAX < 16777216
                UNION ALL
                SELECT '((' || EXPR_SRC || ') IS NULL)'
                  FROM ED_UPLOADS.TMP_CHGT_MAPPING
                 WHERE NOT NULLABLE
               );
        v_cond := NULLIF(v_cond, '');   -- LISTAGG sans ligne renvoie '' et non NULL
        IF (v_cond IS NOT NULL AND v_nb_donnees > 0) THEN
            v_sql := 'UPDATE ED_UPLOADS.TMP_CHGT_BRUT SET EST_REJETEE = TRUE WHERE NUM_LIGNE IN ('
                  || 'SELECT b.NUM_LIGNE FROM ED_UPLOADS.TMP_CHGT_BRUT b WHERE ' || v_filtre || ' AND (' || v_cond || '))';
            EXECUTE IMMEDIATE :v_sql;
            SELECT COUNT_IF(EST_REJETEE) INTO :v_n FROM ED_UPLOADS.TMP_CHGT_BRUT;
            v_nb_invalides := COALESCE(v_n, 0) - v_nb_mal_formees;
        END IF;

        -- Aucune ligne valide, ou part de lignes écartées au-delà du seuil (% des lignes de données lues,
        -- illisibles comprises, hors en-tête et lignes vides) : fichier refusé
        v_nb_ecartees := COALESCE(v_lignes_rejetees, 0) + v_nb_mal_formees + v_nb_invalides;
        IF (v_nb_donnees > 0 AND v_nb_donnees - v_nb_mal_formees - v_nb_invalides <= 0) THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, NB_LIGNES, MESSAGE)
            SELECT 'ERREUR', 'TOUTES_LIGNES_ECARTEES', :v_nb_ecartees,
                   'Aucune ligne valide : toutes les lignes sont ecartees, fichier refuse pour ne pas vider la table';
        ELSEIF (v_nb_ecartees * 100 > v_seuil_rejet * (v_nb_donnees + COALESCE(v_lignes_rejetees, 0))) THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, NB_LIGNES, MESSAGE)
            SELECT 'ERREUR', 'TROP_DE_LIGNES_ECARTEES', :v_nb_ecartees,
                   :v_nb_ecartees || ' ligne(s) ecartee(s) sur ' || (:v_nb_donnees + COALESCE(:v_lignes_rejetees, 0))
                   || ' (' || ROUND(:v_nb_ecartees * 100 / (:v_nb_donnees + COALESCE(:v_lignes_rejetees, 0)), 2)
                   || ' %), au-dela du seuil tolere de ' || :v_seuil_rejet::FLOAT
                   || ' % (options.seuil_lignes_rejetees) : fichier refuse';
        END IF;

        SELECT COUNT_IF(NIVEAU = 'ERREUR') INTO :v_n FROM ED_UPLOADS.TMP_CHGT_ANOMALIES;
        IF (v_n > 0) THEN
            RAISE e_bloquant;
        END IF;

        -- -------------------------------------------------------------
        -- 8. Insertion des lignes converties dans la table temporaire typée
        -- -------------------------------------------------------------
        SELECT LISTAGG('"' || REPLACE(NOM_COLONNE, '"', '""') || '"', ', ') WITHIN GROUP (ORDER BY POSITION_CIBLE),
               LISTAGG(EXPR_CONV, ', ') WITHIN GROUP (ORDER BY POSITION_CIBLE)
          INTO :v_ins_cols, :v_ins_vals
          FROM ED_UPLOADS.TMP_CHGT_MAPPING;

        SELECT LISTAGG('"' || REPLACE(NOM_COLONNE, '"', '""') || '"', ', ') WITHIN GROUP (ORDER BY POSITION),
               LISTAGG(CASE NOM_NORMALISE
                           WHEN 'NOM_FICHIER'       THEN ED_UPLOADS.FN_CHGT_LITTERAL(:v_nom_court)
                           WHEN 'NUM_LIGNE_FICHIER' THEN 'b.NUM_LIGNE'
                           WHEN 'ID_EXECUTION'      THEN ED_UPLOADS.FN_CHGT_LITTERAL(:P_ID_EXECUTION)
                           ELSE 'ED_UPLOADS.FN_CHGT_MAINTENANT()'
                       END, ', ') WITHIN GROUP (ORDER BY POSITION)
          INTO :v_tech_cols, :v_tech_vals
          FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE
         WHERE TECHNIQUE;

        v_tech_cols := NULLIF(v_tech_cols, '');   -- table sans colonne technique : LISTAGG renvoie ''
        v_tech_vals := NULLIF(v_tech_vals, '');
        v_sql := 'INSERT INTO ED_UPLOADS.TMP_CHGT_CIBLE (' || v_ins_cols
              || IFF(v_tech_cols IS NULL, '', ', ' || v_tech_cols) || ') '
              || 'SELECT ' || v_ins_vals || IFF(v_tech_vals IS NULL, '', ', ' || v_tech_vals)
              || ' FROM ED_UPLOADS.TMP_CHGT_BRUT b WHERE ' || v_filtre;
        EXECUTE IMMEDIATE :v_sql;
        SELECT $1 INTO :v_nb_temp FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

        UPDATE ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE
           SET ALIMENTEE = TRUE
         WHERE TECHNIQUE
            OR NOM_COLONNE IN (SELECT NOM_COLONNE FROM ED_UPLOADS.TMP_CHGT_MAPPING);

        IF (v_nb_temp <> v_nb_donnees - v_nb_mal_formees - v_nb_invalides) THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, NB_LIGNES, MESSAGE)
            SELECT 'ERREUR', 'ECART_LIGNES', ABS(:v_nb_donnees - :v_nb_mal_formees - :v_nb_invalides - :v_nb_temp),
                   'Lignes inserees en table temporaire (' || :v_nb_temp || ') differentes des lignes de donnees retenues ('
                   || (:v_nb_donnees - :v_nb_mal_formees - :v_nb_invalides) || ' = ' || :v_nb_donnees || ' lues - '
                   || (:v_nb_mal_formees + :v_nb_invalides) || ' ecartees)';
        END IF;

    EXCEPTION
        WHEN e_bloquant THEN
            NULL;   -- anomalies déjà enregistrées dans TMP_CHGT_ANOMALIES
        WHEN OTHER THEN
            v_err := SQLERRM;
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, MESSAGE)
            SELECT 'ERREUR', 'ERREUR_TECHNIQUE', 'Erreur inattendue pendant la preparation du fichier : ' || :v_err;
    END;

    -- -----------------------------------------------------------------
    -- 9. Journalisation du fichier
    -- -----------------------------------------------------------------
    INSERT INTO ED_UPLOADS.LOG_CHARGEMENT_ERREUR
        (ID_EXECUTION, ID_REGLE, STAGE, NOM_FICHIER, TABLE_CIBLE, NIVEAU, CODE_ANOMALIE, COLONNE,
         NB_LIGNES, NUMERO_LIGNE, EXEMPLE_VALEUR, MESSAGE, DT_ANOMALIE)
    SELECT :P_ID_EXECUTION, :P_ID_REGLE, :P_STAGE, :P_FICHIER, :P_TABLE_CIBLE, NIVEAU, CODE_ANOMALIE, LEFT(COLONNE, 2000),
           NB_LIGNES, NUMERO_LIGNE, LEFT(EXEMPLE_VALEUR, 1000), MESSAGE,
           ED_UPLOADS.FN_CHGT_MAINTENANT()
      FROM ED_UPLOADS.TMP_CHGT_ANOMALIES
     WHERE NIVEAU <> 'INFO';   -- le log ne garde que les vraies anomalies (ERREUR, AVERTISSEMENT)

    -- Comptage seul : avec LISTAGG(DISTINCT ...) dans la même requête, une table d'anomalies vide
    -- (fichier parfait sur une table existante) rendait NULL au lieu de 0 et le fichier passait en ERREUR
    -- sans message. COALESCE par sécurité.
    SELECT COUNT_IF(NIVEAU = 'ERREUR'), COUNT_IF(NIVEAU = 'AVERTISSEMENT')
      INTO :v_nb_erreurs, :v_nb_avert
      FROM ED_UPLOADS.TMP_CHGT_ANOMALIES;
    v_nb_erreurs := COALESCE(v_nb_erreurs, 0);
    v_nb_avert   := COALESCE(v_nb_avert, 0);

    v_statut := IFF(v_nb_erreurs = 0, 'VALIDE', 'ERREUR');
    IF (v_nb_erreurs > 0) THEN
        SELECT LISTAGG(DISTINCT CODE_ANOMALIE, ', ')
          INTO :v_message
          FROM ED_UPLOADS.TMP_CHGT_ANOMALIES
         WHERE NIVEAU = 'ERREUR';
        v_message := 'Erreurs : ' || COALESCE(NULLIF(v_message, ''), 'voir le detail') || '. Detail dans LOG_CHARGEMENT_ERREUR';
        v_nb_temp := 0;
    ELSE
        v_message := NULL;
    END IF;

    -- Avertissements : nombre de lignes écartées et raison, lisibles directement dans LOG_CHARGEMENT_FICHIER
    IF (v_nb_avert > 0) THEN
        SELECT LISTAGG(CODE_ANOMALIE || IFF(COLONNE IS NULL, '', ' [' || LEFT(COLONNE, 100) || ']')
                       || IFF(NB_LIGNES IS NULL, '', ' : ' || NB_LIGNES || ' ligne(s)')
                       || IFF(NUMERO_LIGNE IS NULL, '', ', 1re ligne ' || NUMERO_LIGNE), ' ; ')
                   WITHIN GROUP (ORDER BY CODE_ANOMALIE, COLONNE)
          INTO :v_message_avert
          FROM ED_UPLOADS.TMP_CHGT_ANOMALIES
         WHERE NIVEAU = 'AVERTISSEMENT';
        v_message := LEFT(COALESCE(v_message || '. ', '')
                     || IFF(v_nb_ecartees > 0, v_nb_ecartees || ' ligne(s) ecartee(s). ', '')
                     || 'Avertissements : ' || COALESCE(NULLIF(v_message_avert, ''), 'voir LOG_CHARGEMENT_ERREUR'), 10000);
    END IF;

    UPDATE ED_UPLOADS.LOG_CHARGEMENT_FICHIER
       SET STATUT                     = :v_statut,
           FICHIER_CONVERTI           = :v_fichier_converti,
           NB_COLONNES_FICHIER        = :v_nb_col_fichier,
           NB_COLONNES_TABLE          = :v_nb_col_table,
           NB_LIGNES_FICHIER          = :v_nb_lignes_fichier,
           NB_LIGNES_REJETEES         = :v_lignes_rejetees,
           NB_LIGNES_VIDES            = :v_nb_lignes_vides,
           NB_LIGNES_TABLE_TEMPORAIRE = :v_nb_temp,
           NB_ERREURS                 = :v_nb_erreurs,
           NB_AVERTISSEMENTS          = :v_nb_avert,
           MESSAGE                    = :v_message,
           QUERY_ID_COPY              = :v_qid_copy,
           DT_FIN                     = ED_UPLOADS.FN_CHGT_MAINTENANT()
     WHERE ID_EXECUTION = :P_ID_EXECUTION
       AND STAGE        = :P_STAGE
       AND NOM_FICHIER  = :P_FICHIER
       AND TABLE_CIBLE  = :P_TABLE_CIBLE;

    DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_BRUT;
    DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER;
    DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_MAPPING;
    DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_INFERENCE;
    DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_ANOMALIES;

    RETURN OBJECT_CONSTRUCT(
        'statut', v_statut,
        'nb_lignes_fichier', v_nb_lignes_fichier,
        'nb_lignes_table_temporaire', v_nb_temp,
        'nb_erreurs', v_nb_erreurs,
        'nb_avertissements', v_nb_avert);
END;
$$;
