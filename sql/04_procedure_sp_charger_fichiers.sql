-- =====================================================================
-- 04 - SP_CHARGER_FICHIERS : point d'entrée (appelé par Airflow)
--
-- Reçoit la liste des fichiers déposés, trouve la règle de chaque fichier
-- (META_CHARGEMENT_FICHIER), puis traite les tables cibles une par une :
--
--   1. structure de la table finale lue dans INFORMATION_SCHEMA (ou table absente)
--   2. chaque fichier est lu, contrôlé et chargé en table TEMPORAIRE typée
--      (SP_CHGT_PREPARER_FICHIER) ; la table finale n'est pas touchée
--   3. si un fichier de la table est en erreur : aucun fichier de cette table n'est chargé
--      (les autres passent ANNULE), la table finale reste intacte
--   4. sinon : création de la table si absente, puis dans une transaction
--      INSERT OVERWRITE (mode OVERWRITE) ou INSERT (mode APPEND) depuis la table temporaire,
--      contrôle du nombre de lignes écrites, COMMIT (ou ROLLBACK)
--   5. la table temporaire est supprimée, les logs sont complétés
--
-- Pas de TRUNCATE, pas de SWAP : si l'insertion échoue, la transaction est annulée
-- et la table finale garde exactement son contenu précédent.
--
-- Paramètres :
--   P_FICHIERS     liste des fichiers : '@BD.SCHEMA.STAGE/chemin/fichier.csv' (recommandé),
--                  {"stage": "BD.SCHEMA.STAGE", "fichier": "chemin/fichier.csv"}, ou 'chemin/fichier.csv' + P_STAGE
--   P_STAGE        stage par défaut des chemins relatifs (facultatif)
--   P_DRY_RUN      TRUE = simulation : tous les contrôles, aucune écriture en table finale, aucune création
--   P_ERREUR_SI_KO TRUE = lève une exception si un fichier est en erreur (la tâche Airflow échoue)
--   P_FORCER       TRUE = recharge en mode APPEND un fichier déjà chargé
--
-- Retour : VARIANT {id_execution, statut, nb_fichiers_recus, nb_fichiers_charges, ..., nb_lignes_chargees}
-- Suivi  : LOG_CHARGEMENT_EXECUTION, LOG_CHARGEMENT_FICHIER, LOG_CHARGEMENT_ERREUR (même ID_EXECUTION)
-- =====================================================================

-- Ancienne version (4 paramètres) : supprimée pour éviter deux procédures de même nom
DROP PROCEDURE IF EXISTS BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY, VARCHAR, BOOLEAN, BOOLEAN);

CREATE OR REPLACE PROCEDURE BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(
    P_FICHIERS     ARRAY,
    P_STAGE        VARCHAR DEFAULT NULL,
    P_DRY_RUN      BOOLEAN DEFAULT FALSE,
    P_ERREUR_SI_KO BOOLEAN DEFAULT TRUE,
    P_FORCER       BOOLEAN DEFAULT FALSE
)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    e_ko    EXCEPTION (-20001, 'SP_CHARGER_FICHIERS : au moins un fichier en erreur. Voir LOG_CHARGEMENT_EXECUTION, LOG_CHARGEMENT_FICHIER et LOG_CHARGEMENT_ERREUR (derniere execution).');
    e_param EXCEPTION (-20002, 'SP_CHARGER_FICHIERS : liste de fichiers absente (P_FICHIERS NULL).');

    v_run            VARCHAR DEFAULT UUID_STRING();
    v_dry            BOOLEAN;
    v_forcer         BOOLEAN;
    v_stage_defaut   VARCHAR;
    v_maintenant     TIMESTAMP_NTZ;
    v_t0             TIMESTAMP_NTZ;

    -- Table en cours
    v_base           VARCHAR;
    v_schema         VARCHAR;
    v_table          VARCHAR;
    v_table_complete VARCHAR;
    v_mode           VARCHAR;
    v_nb_modes       INTEGER;
    v_creer          BOOLEAN;
    v_table_existe   BOOLEAN;
    v_table_creee    BOOLEAN;
    v_code_table     VARCHAR;
    v_msg_table      VARCHAR;
    v_etape          VARCHAR;
    v_def            VARCHAR;
    v_cols           VARCHAR;
    v_sql            VARCHAR;
    v_qid            VARCHAR;
    v_err            VARCHAR;
    v_n              INTEGER;
    v_nb_err_tbl     INTEGER;
    v_nb_valides     INTEGER;
    v_nb_temp        INTEGER;
    v_nb_inseres     INTEGER;
    v_nb_finale      INTEGER;

    -- Fichier en cours
    v_stage_f        VARCHAR;
    v_fichier_f      VARCHAR;
    v_stage_conv     VARCHAR;
    v_regle_f        NUMBER;

    -- Bilan
    v_nb_recus       INTEGER DEFAULT 0;
    v_nb_charges     INTEGER DEFAULT 0;
    v_nb_deja        INTEGER DEFAULT 0;
    v_nb_erreur      INTEGER DEFAULT 0;
    v_nb_annules     INTEGER DEFAULT 0;
    v_nb_nr          INTEGER DEFAULT 0;
    v_nb_amb         INTEGER DEFAULT 0;
    v_nb_avert       INTEGER DEFAULT 0;
    v_nb_lignes      INTEGER DEFAULT 0;
    v_statut         VARCHAR;
    v_resultat       VARIANT;

    rs_tables        RESULTSET;
    rs_fichiers      RESULTSET;
    rs_conversion    RESULTSET;
BEGIN
    IF (P_FICHIERS IS NULL) THEN
        RAISE e_param;
    END IF;
    v_dry          := COALESCE(P_DRY_RUN, FALSE);
    v_forcer       := COALESCE(P_FORCER, FALSE);
    v_stage_defaut := UPPER(LTRIM(TRIM(COALESCE(P_STAGE, '')), '@'));
    v_t0           := CONVERT_TIMEZONE('Europe/Paris', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ;

    INSERT INTO BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_EXECUTION
        (ID_EXECUTION, DT_DEBUT, UTILISATEUR, ROLE_EXECUTION, ENTREPOT, MODE_SIMULATION, FORCER, STATUT, PARAMETRES)
    SELECT :v_run, :v_t0, CURRENT_USER(), CURRENT_ROLE(), CURRENT_WAREHOUSE(), :v_dry, :v_forcer, 'EN_COURS',
           OBJECT_CONSTRUCT('fichiers', :P_FICHIERS, 'stage', :P_STAGE, 'dry_run', :v_dry,
                            'erreur_si_ko', :P_ERREUR_SI_KO, 'forcer', :v_forcer);

    BEGIN
        -- -------------------------------------------------------------
        -- 1. Liste reçue -> (stage, fichier), dédoublonnée
        --    Stage absent ou invalide => STAGE NULL => fichier NON_RECONNU
        -- -------------------------------------------------------------
        CREATE OR REPLACE TEMPORARY TABLE BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_FICHIERS AS
            WITH L AS (
                SELECT TRIM(f.VALUE::VARCHAR) AS CHEMIN, IS_OBJECT(f.VALUE) AS EST_OBJET, f.VALUE AS V
                  FROM TABLE(FLATTEN(INPUT => :P_FICHIERS)) f
                 WHERE f.VALUE IS NOT NULL
            ),
            P AS (
                SELECT CASE WHEN EST_OBJET THEN UPPER(LTRIM(TRIM(V:stage::VARCHAR), '@'))
                            WHEN CHEMIN LIKE '@%' THEN UPPER(SPLIT_PART(LTRIM(CHEMIN, '@'), '/', 1))
                            ELSE NULLIF(:v_stage_defaut, '') END AS S,
                       LTRIM(CASE WHEN EST_OBJET THEN TRIM(COALESCE(V:fichier::VARCHAR, V:file::VARCHAR, V:path::VARCHAR))
                                  WHEN CHEMIN LIKE '@%' THEN SUBSTR(LTRIM(CHEMIN, '@'),
                                                                    LENGTH(SPLIT_PART(LTRIM(CHEMIN, '@'), '/', 1)) + 2)
                                  ELSE CHEMIN END, '/') AS NOM_FICHIER
                  FROM L
            )
            SELECT DISTINCT IFF(REGEXP_LIKE(S, '[A-Za-z0-9_.$"]+'), S, NULL) AS STAGE, NOM_FICHIER
              FROM P
             WHERE NOM_FICHIER IS NOT NULL AND NOM_FICHIER <> ''
               -- CSV temporaires issus des XLSX (sous-dossier _conversion_chgt/ du stage) : jamais chargés
               AND NOT STARTSWITH(NOM_FICHIER, '_conversion_chgt/');
        SELECT COUNT(*) INTO :v_nb_recus FROM BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_FICHIERS;

        -- -------------------------------------------------------------
        -- 2. Fichier -> règle : même stage et chemin conforme au PATTERN_FICHIER (regex, correspondance complète)
        -- -------------------------------------------------------------
        CREATE OR REPLACE TEMPORARY TABLE BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_CORRESPONDANCE AS
            SELECT x.*,
                   x.BASE_CIBLE || '.' || x.SCHEMA_CIBLE || '.' || x.TABLE_CIBLE AS TABLE_COMPLETE,
                   (x.NB_REGLES = 1 AND x.MODE_CHARGEMENT = 'APPEND' AND NOT :v_forcer
                    AND d.NOM_FICHIER IS NOT NULL) AS DEJA_CHARGE
              FROM (SELECT t.STAGE, t.NOM_FICHIER, r.ID_REGLE,
                           COUNT(r.ID_REGLE) OVER (PARTITION BY t.STAGE, t.NOM_FICHIER)     AS NB_REGLES,
                           LISTAGG(r.ID_REGLE, ', ') OVER (PARTITION BY t.STAGE, t.NOM_FICHIER) AS REGLES,
                           UPPER(TRIM(COALESCE(r.BASE_CIBLE, 'BD_LEGACY_SDD_C3')))       AS BASE_CIBLE,
                           UPPER(TRIM(r.SCHEMA_CIBLE))                                     AS SCHEMA_CIBLE,
                           UPPER(TRIM(r.TABLE_CIBLE))                                      AS TABLE_CIBLE,
                           UPPER(TRIM(COALESCE(r.MODE_CHARGEMENT, 'OVERWRITE')))           AS MODE_CHARGEMENT,
                           COALESCE(r.CREER_TABLE_SI_ABSENTE, TRUE)                        AS CREER_TABLE_SI_ABSENTE
                      FROM BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_FICHIERS t
                      LEFT JOIN BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER r
                             ON COALESCE(r.ACTIF, TRUE)
                            AND UPPER(LTRIM(TRIM(r.NOM_STAGE), '@')) = t.STAGE
                            AND REGEXP_LIKE(t.NOM_FICHIER, r.PATTERN_FICHIER)) x
              LEFT JOIN (SELECT DISTINCT STAGE, NOM_FICHIER, TABLE_CIBLE
                           FROM BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER
                          WHERE STATUT IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT')) d
                     ON d.STAGE = x.STAGE AND d.NOM_FICHIER = x.NOM_FICHIER
                    AND d.TABLE_CIBLE = x.BASE_CIBLE || '.' || x.SCHEMA_CIBLE || '.' || x.TABLE_CIBLE;

        v_maintenant := CONVERT_TIMEZONE('Europe/Paris', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ;

        -- Fichiers sans règle ou avec plusieurs règles : refusés
        INSERT INTO BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER
            (ID_EXECUTION, STAGE, NOM_FICHIER, STATUT, NB_LIGNES_TABLE_FINALE, NB_ERREURS, NB_AVERTISSEMENTS,
             TABLE_CREEE, MESSAGE, DT_DEBUT, DT_FIN)
        SELECT DISTINCT :v_run, STAGE, NOM_FICHIER, IFF(NB_REGLES = 0, 'NON_RECONNU', 'AMBIGU'), 0, 1, 0, FALSE,
               IFF(NB_REGLES = 0,
                   IFF(STAGE IS NULL, 'Stage absent ou invalide dans la liste recue',
                       'Aucune regle active de META_CHARGEMENT_FICHIER pour ce stage et ce nom de fichier'),
                   'Plusieurs regles actives correspondent (ID_REGLE ' || REGLES || ') : rendre les PATTERN_FICHIER exclusifs'),
               :v_maintenant, :v_maintenant
          FROM BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_CORRESPONDANCE
         WHERE NB_REGLES <> 1;

        INSERT INTO BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_ERREUR
            (ID_EXECUTION, STAGE, NOM_FICHIER, NIVEAU, CODE_ANOMALIE, MESSAGE, DT_ANOMALIE)
        SELECT DISTINCT :v_run, STAGE, NOM_FICHIER, 'ERREUR', IFF(NB_REGLES = 0, 'FICHIER_NON_RECONNU', 'FICHIER_AMBIGU'),
               IFF(NB_REGLES = 0,
                   IFF(STAGE IS NULL, 'Stage absent ou invalide dans la liste recue',
                       'Aucune regle active de META_CHARGEMENT_FICHIER pour ce stage et ce nom de fichier'),
                   'Plusieurs regles actives correspondent (ID_REGLE ' || REGLES || ')'),
               :v_maintenant
          FROM BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_CORRESPONDANCE
         WHERE NB_REGLES <> 1;

        -- Mode APPEND : fichier déjà chargé avec succès => ignoré (évite les doublons), sauf P_FORCER
        INSERT INTO BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER
            (ID_EXECUTION, ID_REGLE, STAGE, NOM_FICHIER, TABLE_CIBLE, MODE_CHARGEMENT, STATUT, NB_LIGNES_TABLE_FINALE,
             NB_ERREURS, NB_AVERTISSEMENTS, TABLE_CREEE, MESSAGE, DT_DEBUT, DT_FIN)
        SELECT :v_run, ID_REGLE, STAGE, NOM_FICHIER, TABLE_COMPLETE, MODE_CHARGEMENT, 'DEJA_CHARGE', 0, 0, 0, FALSE,
               'Fichier deja charge dans cette table (mode APPEND) : ignore. Relancer avec P_FORCER = TRUE pour le recharger',
               :v_maintenant, :v_maintenant
          FROM BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_CORRESPONDANCE
         WHERE DEJA_CHARGE;

        -- -------------------------------------------------------------
        -- 3. Une table cible à la fois
        -- -------------------------------------------------------------
        rs_tables := (SELECT BASE_CIBLE, SCHEMA_CIBLE, TABLE_CIBLE, TABLE_COMPLETE,
                             COUNT(DISTINCT MODE_CHARGEMENT) AS NB_MODES,
                             MIN(MODE_CHARGEMENT)            AS MODE_CHARGEMENT,
                             BOOLAND_AGG(CREER_TABLE_SI_ABSENTE) AS CREER
                        FROM BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_CORRESPONDANCE
                       WHERE NB_REGLES = 1 AND NOT DEJA_CHARGE
                       GROUP BY BASE_CIBLE, SCHEMA_CIBLE, TABLE_CIBLE, TABLE_COMPLETE
                       ORDER BY TABLE_COMPLETE);

        FOR t IN rs_tables DO
            v_base           := t.BASE_CIBLE;
            v_schema         := t.SCHEMA_CIBLE;
            v_table          := t.TABLE_CIBLE;
            v_table_complete := t.TABLE_COMPLETE;
            v_nb_modes       := t.NB_MODES;
            v_mode           := t.MODE_CHARGEMENT;
            v_creer          := t.CREER;
            v_table_creee    := FALSE;
            v_code_table     := NULL;
            v_msg_table      := NULL;
            v_etape          := 'ERREUR_TECHNIQUE';

            BEGIN
                -- Configuration de la règle
                IF (NOT REGEXP_LIKE(COALESCE(v_base, '') || '.' || COALESCE(v_schema, '') || '.' || COALESCE(v_table, ''),
                                    '[A-Z0-9_$]+[.][A-Z0-9_$]+[.][A-Z0-9_$]+')) THEN
                    v_code_table := 'CONFIG_INVALIDE';
                    v_msg_table  := 'BASE_CIBLE, SCHEMA_CIBLE ou TABLE_CIBLE vide ou avec des caracteres non autorises (A-Z, 0-9, _, $)';
                ELSEIF (v_nb_modes > 1 OR v_mode NOT IN ('OVERWRITE', 'APPEND')) THEN
                    v_code_table := 'CONFIG_INVALIDE';
                    v_msg_table  := 'MODE_CHARGEMENT doit etre OVERWRITE ou APPEND, et identique pour toutes les regles de la table';
                END IF;

                IF (v_code_table IS NULL) THEN
                    -- Structure de la table finale
                    CREATE OR REPLACE TEMPORARY TABLE BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_COLONNES_CIBLE (
                        POSITION NUMBER, NOM_COLONNE VARCHAR, NOM_NORMALISE VARCHAR, TYPE_BASE VARCHAR, TYPE_SQL VARCHAR,
                        LONGUEUR_MAX NUMBER, NUM_PRECISION NUMBER, NUM_SCALE NUMBER, NULLABLE BOOLEAN,
                        OBLIGATOIRE BOOLEAN, TECHNIQUE BOOLEAN, ALIMENTEE BOOLEAN);
                    DROP TABLE IF EXISTS BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_CIBLE;

                    v_sql := 'INSERT INTO BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_COLONNES_CIBLE '
                          || 'SELECT POS, NOM, NORM, TYPE_BASE, TYPE_SQL, LONGUEUR, PREC, ECH, NULLABLE, '
                          || 'NOT TECH AND DEFAUT IS NULL AND COALESCE(IDENTITE, ''NO'') = ''NO'', TECH, FALSE '
                          || 'FROM (SELECT c.ORDINAL_POSITION AS POS, c.COLUMN_NAME AS NOM, '
                          || 'BD_LEGACY_SDD_C3.BSPOC.FN_CHGT_NORMALISER_NOM(c.COLUMN_NAME) AS NORM, c.DATA_TYPE AS TYPE_BASE, '
                          || 'BD_LEGACY_SDD_C3.BSPOC.FN_CHGT_TYPE_SQL(c.DATA_TYPE, c.CHARACTER_MAXIMUM_LENGTH, '
                          || 'c.NUMERIC_PRECISION, c.NUMERIC_SCALE, c.DATETIME_PRECISION) AS TYPE_SQL, '
                          || 'c.CHARACTER_MAXIMUM_LENGTH AS LONGUEUR, c.NUMERIC_PRECISION AS PREC, c.NUMERIC_SCALE AS ECH, '
                          || 'c.IS_NULLABLE = ''YES'' AS NULLABLE, c.COLUMN_DEFAULT AS DEFAUT, c.IS_IDENTITY AS IDENTITE, '
                          || 'BD_LEGACY_SDD_C3.BSPOC.FN_CHGT_NORMALISER_NOM(c.COLUMN_NAME) '
                          || 'IN (''NOM_FICHIER'', ''NUM_LIGNE_FICHIER'', ''ID_EXECUTION'', ''DT_INSERT'') AS TECH '
                          || 'FROM ' || v_base || '.INFORMATION_SCHEMA.COLUMNS c '
                          || 'JOIN ' || v_base || '.INFORMATION_SCHEMA.TABLES tb '
                          || 'ON tb.TABLE_SCHEMA = c.TABLE_SCHEMA AND tb.TABLE_NAME = c.TABLE_NAME AND tb.TABLE_TYPE = ''BASE TABLE'' '
                          || 'WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ?)';
                    EXECUTE IMMEDIATE :v_sql USING (v_schema, v_table);

                    SELECT COUNT(*) INTO :v_n FROM BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_COLONNES_CIBLE;
                    v_table_existe := (v_n > 0);

                    IF (NOT v_table_existe AND NOT v_creer) THEN
                        v_code_table := 'TABLE_ABSENTE';
                        v_msg_table  := 'Table ' || v_table_complete || ' introuvable et CREER_TABLE_SI_ABSENTE = FALSE';
                    ELSEIF (v_table_existe) THEN
                        -- Table temporaire typée comme la table finale (sans contraintes ni défauts)
                        SELECT LISTAGG('"' || REPLACE(NOM_COLONNE, '"', '""') || '" ' || TYPE_SQL, ', ')
                                   WITHIN GROUP (ORDER BY POSITION)
                          INTO :v_def
                          FROM BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_COLONNES_CIBLE;
                        v_sql := 'CREATE OR REPLACE TEMPORARY TABLE BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_CIBLE (' || v_def || ')';
                        EXECUTE IMMEDIATE :v_sql;
                    END IF;
                END IF;

                IF (v_code_table IS NULL) THEN
                    -- Préparation de chaque fichier en table temporaire
                    rs_fichiers := (SELECT STAGE, NOM_FICHIER, ID_REGLE
                                      FROM BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_CORRESPONDANCE
                                     WHERE NB_REGLES = 1 AND NOT DEJA_CHARGE AND TABLE_COMPLETE = :v_table_complete
                                     ORDER BY NOM_FICHIER);
                    FOR f IN rs_fichiers DO
                        v_stage_f   := f.STAGE;
                        v_fichier_f := f.NOM_FICHIER;
                        v_regle_f   := f.ID_REGLE;
                        BEGIN
                            CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHGT_PREPARER_FICHIER(:v_run, :v_regle_f, :v_stage_f, :v_fichier_f, :v_table_complete);
                        EXCEPTION
                            WHEN OTHER THEN
                                v_err := SQLERRM;
                                v_maintenant := CONVERT_TIMEZONE('Europe/Paris', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ;
                                INSERT INTO BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_ERREUR
                                    (ID_EXECUTION, ID_REGLE, STAGE, NOM_FICHIER, TABLE_CIBLE, NIVEAU, CODE_ANOMALIE, MESSAGE, DT_ANOMALIE)
                                SELECT :v_run, :v_regle_f, :v_stage_f, :v_fichier_f, :v_table_complete, 'ERREUR', 'ERREUR_TECHNIQUE',
                                       'Echec de SP_CHGT_PREPARER_FICHIER : ' || :v_err, :v_maintenant;
                                MERGE INTO BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER l
                                USING (SELECT 1 AS UN) s
                                   ON l.ID_EXECUTION = :v_run AND l.STAGE = :v_stage_f AND l.NOM_FICHIER = :v_fichier_f
                                  AND l.TABLE_CIBLE = :v_table_complete
                                WHEN MATCHED THEN UPDATE SET
                                    STATUT = 'ERREUR', NB_ERREURS = COALESCE(l.NB_ERREURS, 0) + 1, NB_LIGNES_TABLE_TEMPORAIRE = 0,
                                    MESSAGE = 'Erreur technique : ' || :v_err, DT_FIN = :v_maintenant
                                WHEN NOT MATCHED THEN INSERT
                                    (ID_EXECUTION, ID_REGLE, STAGE, NOM_FICHIER, TABLE_CIBLE, MODE_CHARGEMENT, STATUT,
                                     NB_LIGNES_TABLE_TEMPORAIRE, NB_ERREURS, NB_AVERTISSEMENTS, TABLE_CREEE, MESSAGE, DT_DEBUT, DT_FIN)
                                VALUES (:v_run, :v_regle_f, :v_stage_f, :v_fichier_f, :v_table_complete, :v_mode, 'ERREUR',
                                        0, 1, 0, FALSE, 'Erreur technique : ' || :v_err, :v_maintenant, :v_maintenant);
                        END;
                    END FOR;

                    -- Bilan de la table
                    SELECT COUNT_IF(STATUT = 'ERREUR'), COUNT_IF(STATUT = 'VALIDE'),
                           COALESCE(SUM(IFF(STATUT = 'VALIDE', NB_LIGNES_TABLE_TEMPORAIRE, 0)), 0)
                      INTO :v_nb_err_tbl, :v_nb_valides, :v_nb_temp
                      FROM BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER
                     WHERE ID_EXECUTION = :v_run AND TABLE_CIBLE = :v_table_complete;
                    v_maintenant := CONVERT_TIMEZONE('Europe/Paris', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ;

                    IF (v_nb_err_tbl > 0) THEN
                        -- Tout ou rien par table : la table finale n'est pas touchée
                        UPDATE BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER
                           SET STATUT = 'ANNULE', NB_LIGNES_TABLE_FINALE = 0, ECART_LIGNES = NB_LIGNES_FICHIER,
                               MESSAGE = 'Fichier valide mais non charge : ' || :v_nb_err_tbl
                                         || ' autre(s) fichier(s) de la meme table en erreur. Table finale inchangee',
                               DT_FIN = :v_maintenant
                         WHERE ID_EXECUTION = :v_run AND TABLE_CIBLE = :v_table_complete AND STATUT = 'VALIDE';
                        UPDATE BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER
                           SET NB_LIGNES_TABLE_FINALE = 0, ECART_LIGNES = NB_LIGNES_FICHIER
                         WHERE ID_EXECUTION = :v_run AND TABLE_CIBLE = :v_table_complete AND STATUT = 'ERREUR';

                    ELSEIF (v_nb_valides > 0 AND v_dry) THEN
                        UPDATE BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER
                           SET STATUT = 'A_CHARGER', NB_LIGNES_TABLE_FINALE = 0,
                               MESSAGE = 'Simulation : fichier valide, ' || NB_LIGNES_TABLE_TEMPORAIRE || ' ligne(s) seraient chargees'
                                         || IFF(:v_table_existe, '', ' (table creee au chargement reel)'),
                               DT_FIN = :v_maintenant
                         WHERE ID_EXECUTION = :v_run AND TABLE_CIBLE = :v_table_complete AND STATUT = 'VALIDE';

                    ELSEIF (v_nb_valides > 0) THEN
                        -- Création de la table finale si absente (structure définie par le premier fichier)
                        v_etape := 'CREATION_TABLE_ECHEC';
                        IF (NOT v_table_existe) THEN
                            SELECT LISTAGG('"' || REPLACE(NOM_COLONNE, '"', '""') || '" ' || TYPE_SQL, ', ')
                                       WITHIN GROUP (ORDER BY POSITION)
                              INTO :v_def
                              FROM BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_COLONNES_CIBLE;
                            v_sql := 'CREATE TABLE ' || v_table_complete || ' (' || v_def || ') '
                                  || 'COMMENT = ''Creee par SP_CHARGER_FICHIERS (execution ' || v_run || ')''';
                            EXECUTE IMMEDIATE :v_sql;
                            v_table_creee := TRUE;
                        END IF;

                        -- Écriture en table finale, dans une transaction
                        v_etape := 'INSERTION_ECHEC';
                        SELECT LISTAGG('"' || REPLACE(NOM_COLONNE, '"', '""') || '"', ', ') WITHIN GROUP (ORDER BY POSITION)
                          INTO :v_cols
                          FROM BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_COLONNES_CIBLE
                         WHERE ALIMENTEE;

                        BEGIN TRANSACTION;
                        v_sql := 'INSERT ' || IFF(v_mode = 'OVERWRITE', 'OVERWRITE ', '') || 'INTO ' || v_table_complete
                              || ' (' || v_cols || ') SELECT ' || v_cols || ' FROM BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_CIBLE';
                        EXECUTE IMMEDIATE :v_sql;
                        v_qid := LAST_QUERY_ID();
                        SELECT $1 INTO :v_nb_inseres FROM TABLE(RESULT_SCAN(:v_qid));

                        v_nb_finale := v_nb_inseres;
                        IF (v_mode = 'OVERWRITE') THEN
                            v_sql := 'SELECT COUNT(*) FROM ' || v_table_complete;
                            EXECUTE IMMEDIATE :v_sql;
                            SELECT $1 INTO :v_nb_finale FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
                        END IF;

                        IF (v_nb_inseres <> v_nb_temp OR v_nb_finale <> v_nb_temp) THEN
                            ROLLBACK;
                            v_code_table := 'ECART_LIGNES';
                            v_msg_table  := 'Controle apres insertion KO : ' || v_nb_temp || ' ligne(s) en table temporaire, '
                                         || v_nb_inseres || ' inseree(s), ' || v_nb_finale
                                         || ' en table finale. Transaction annulee, table finale inchangee';
                            IF (v_table_creee) THEN
                                v_sql := 'DROP TABLE IF EXISTS ' || v_table_complete;
                                EXECUTE IMMEDIATE :v_sql;
                                v_table_creee := FALSE;
                            END IF;
                        ELSE
                            COMMIT;
                            v_etape := 'ERREUR_TECHNIQUE';
                            v_maintenant := CONVERT_TIMEZONE('Europe/Paris', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ;
                            UPDATE BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER
                               SET STATUT = IFF(NB_AVERTISSEMENTS > 0, 'CHARGE_AVEC_AVERTISSEMENT', 'CHARGE'),
                                   NB_LIGNES_TABLE_FINALE = NB_LIGNES_TABLE_TEMPORAIRE,
                                   ECART_LIGNES = NB_LIGNES_FICHIER - NB_LIGNES_TABLE_TEMPORAIRE,
                                   TABLE_CREEE = :v_table_creee,
                                   QUERY_ID_INSERTION = :v_qid,
                                   MESSAGE = NB_LIGNES_TABLE_TEMPORAIRE || ' ligne(s) chargee(s) sur ' || NB_LIGNES_FICHIER
                                             || ' presente(s) dans le fichier'
                                             || IFF(NB_LIGNES_FICHIER <> NB_LIGNES_TABLE_TEMPORAIRE,
                                                    ' (ecart : lignes vides ou rejetees, voir LOG_CHARGEMENT_ERREUR)', '')
                                             || IFF(:v_mode = 'OVERWRITE', '. Table remplacee (INSERT OVERWRITE)', '. Lignes ajoutees (INSERT)'),
                                   DT_FIN = :v_maintenant
                             WHERE ID_EXECUTION = :v_run AND TABLE_CIBLE = :v_table_complete AND STATUT = 'VALIDE';

                            IF (v_table_creee) THEN
                                INSERT INTO BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_ERREUR
                                    (ID_EXECUTION, TABLE_CIBLE, NIVEAU, CODE_ANOMALIE, MESSAGE, DT_ANOMALIE)
                                SELECT :v_run, :v_table_complete, 'INFO', 'TABLE_CREEE',
                                       'Table creee : ' || :v_def, :v_maintenant;
                            END IF;
                        END IF;
                    END IF;
                END IF;
            EXCEPTION
                WHEN OTHER THEN
                    v_err := SQLERRM;
                    ROLLBACK;
                    IF (v_table_creee) THEN
                        BEGIN
                            v_sql := 'DROP TABLE IF EXISTS ' || v_table_complete;
                            EXECUTE IMMEDIATE :v_sql;
                            v_table_creee := FALSE;
                        EXCEPTION
                            WHEN OTHER THEN
                                NULL;
                        END;
                    END IF;
                    v_code_table := v_etape;
                    v_msg_table  := CASE v_etape
                                        WHEN 'INSERTION_ECHEC' THEN 'Insertion en table finale en echec, transaction annulee (table finale inchangee) : '
                                        WHEN 'CREATION_TABLE_ECHEC' THEN 'Creation de la table finale en echec : '
                                        ELSE 'Erreur technique pendant le traitement de la table : '
                                    END || v_err;
            END;

            -- Erreur au niveau de la table : tous ses fichiers passent en ERREUR
            IF (v_code_table IS NOT NULL) THEN
                v_maintenant := CONVERT_TIMEZONE('Europe/Paris', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ;
                INSERT INTO BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_ERREUR
                    (ID_EXECUTION, ID_REGLE, STAGE, NOM_FICHIER, TABLE_CIBLE, NIVEAU, CODE_ANOMALIE, MESSAGE, DT_ANOMALIE)
                SELECT :v_run, ID_REGLE, STAGE, NOM_FICHIER, :v_table_complete, 'ERREUR', :v_code_table, :v_msg_table, :v_maintenant
                  FROM BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_CORRESPONDANCE
                 WHERE NB_REGLES = 1 AND NOT DEJA_CHARGE AND TABLE_COMPLETE = :v_table_complete;

                MERGE INTO BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER l
                USING (SELECT ID_REGLE, STAGE, NOM_FICHIER
                         FROM BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_CORRESPONDANCE
                        WHERE NB_REGLES = 1 AND NOT DEJA_CHARGE AND TABLE_COMPLETE = :v_table_complete) s
                   ON l.ID_EXECUTION = :v_run AND l.STAGE = s.STAGE AND l.NOM_FICHIER = s.NOM_FICHIER
                  AND l.TABLE_CIBLE = :v_table_complete
                WHEN MATCHED THEN UPDATE SET
                    STATUT = 'ERREUR', NB_ERREURS = COALESCE(l.NB_ERREURS, 0) + 1, NB_LIGNES_TABLE_FINALE = 0,
                    ECART_LIGNES = l.NB_LIGNES_FICHIER, TABLE_CREEE = FALSE,
                    MESSAGE = :v_code_table || ' : ' || :v_msg_table, DT_FIN = :v_maintenant
                WHEN NOT MATCHED THEN INSERT
                    (ID_EXECUTION, ID_REGLE, STAGE, NOM_FICHIER, TABLE_CIBLE, MODE_CHARGEMENT, STATUT, NB_LIGNES_TABLE_FINALE,
                     NB_ERREURS, NB_AVERTISSEMENTS, TABLE_CREEE, MESSAGE, DT_DEBUT, DT_FIN)
                VALUES (:v_run, s.ID_REGLE, s.STAGE, s.NOM_FICHIER, :v_table_complete, :v_mode, 'ERREUR', 0,
                        1, 0, FALSE, :v_code_table || ' : ' || :v_msg_table, :v_maintenant, :v_maintenant);
            END IF;

            DROP TABLE IF EXISTS BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_CIBLE;
            DROP TABLE IF EXISTS BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_COLONNES_CIBLE;
        END FOR;

        -- CSV temporaires issus des XLSX : sous-dossier _conversion_chgt/<id_execution>/ de chaque stage source
        BEGIN
            rs_conversion := (SELECT DISTINCT STAGE
                                FROM BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_FICHIERS
                               WHERE STAGE IS NOT NULL
                                 AND (NOM_FICHIER ILIKE '%.xlsx' OR NOM_FICHIER ILIKE '%.xlsm'));
            FOR c IN rs_conversion DO
                v_stage_conv := c.STAGE;
                BEGIN
                    v_sql := 'REMOVE @' || v_stage_conv || '/_conversion_chgt/' || v_run || '/';
                    EXECUTE IMMEDIATE :v_sql;
                EXCEPTION
                    WHEN OTHER THEN
                        NULL;
                END;
            END FOR;
        EXCEPTION
            WHEN OTHER THEN
                NULL;
        END;

        -- -------------------------------------------------------------
        -- 4. Clôture de l'exécution
        -- -------------------------------------------------------------
        SELECT COUNT_IF(STATUT IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT', 'A_CHARGER')),
               COUNT_IF(STATUT = 'DEJA_CHARGE'),
               COUNT_IF(STATUT = 'ERREUR'),
               COUNT_IF(STATUT = 'ANNULE'),
               COUNT_IF(STATUT = 'NON_RECONNU'),
               COUNT_IF(STATUT = 'AMBIGU'),
               COALESCE(SUM(NB_AVERTISSEMENTS), 0),
               COALESCE(SUM(NB_LIGNES_TABLE_FINALE), 0)
          INTO :v_nb_charges, :v_nb_deja, :v_nb_erreur, :v_nb_annules, :v_nb_nr, :v_nb_amb, :v_nb_avert, :v_nb_lignes
          FROM BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER
         WHERE ID_EXECUTION = :v_run;

        IF (v_nb_recus = 0) THEN
            v_statut := 'AUCUN_FICHIER';
        ELSEIF (v_dry) THEN
            v_statut := IFF(v_nb_erreur + v_nb_annules + v_nb_nr + v_nb_amb = 0, 'SIMULATION_OK', 'SIMULATION_KO');
        ELSEIF (v_nb_erreur + v_nb_annules + v_nb_nr + v_nb_amb = 0) THEN
            v_statut := IFF(v_nb_avert > 0, 'SUCCES_AVEC_AVERTISSEMENTS', 'SUCCES');
        ELSEIF (v_nb_charges + v_nb_deja > 0) THEN
            v_statut := 'PARTIEL';
        ELSE
            v_statut := 'ECHEC';
        END IF;

        v_maintenant := CONVERT_TIMEZONE('Europe/Paris', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ;
        UPDATE BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_EXECUTION
           SET DT_FIN = :v_maintenant, DUREE_SECONDES = DATEDIFF('second', DT_DEBUT, :v_maintenant),
               NB_FICHIERS_RECUS = :v_nb_recus, NB_FICHIERS_CHARGES = :v_nb_charges, NB_FICHIERS_DEJA_CHARGES = :v_nb_deja,
               NB_FICHIERS_EN_ERREUR = :v_nb_erreur, NB_FICHIERS_ANNULES = :v_nb_annules,
               NB_FICHIERS_NON_RECONNUS = :v_nb_nr, NB_FICHIERS_AMBIGUS = :v_nb_amb,
               NB_AVERTISSEMENTS = :v_nb_avert, NB_LIGNES_CHARGEES = :v_nb_lignes, STATUT = :v_statut
         WHERE ID_EXECUTION = :v_run;

        v_resultat := OBJECT_CONSTRUCT(
            'id_execution', v_run, 'run_id', v_run, 'statut', v_statut, 'simulation', v_dry,
            'nb_fichiers_recus', v_nb_recus, 'nb_fichiers_charges', v_nb_charges,
            'nb_fichiers_deja_charges', v_nb_deja, 'nb_fichiers_en_erreur', v_nb_erreur,
            'nb_fichiers_annules', v_nb_annules, 'nb_fichiers_non_reconnus', v_nb_nr,
            'nb_fichiers_ambigus', v_nb_amb, 'nb_avertissements', v_nb_avert,
            'nb_lignes_chargees', v_nb_lignes);

        DROP TABLE IF EXISTS BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_FICHIERS;
        DROP TABLE IF EXISTS BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_CORRESPONDANCE;
    EXCEPTION
        WHEN OTHER THEN
            -- Erreur inattendue : exécution fermée en ECHEC, tables temporaires supprimées, erreur relancée
            v_err := SQLERRM;
            ROLLBACK;
            v_maintenant := CONVERT_TIMEZONE('Europe/Paris', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ;
            UPDATE BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_EXECUTION
               SET DT_FIN = :v_maintenant, DUREE_SECONDES = DATEDIFF('second', DT_DEBUT, :v_maintenant),
                   STATUT = 'ECHEC', MESSAGE = :v_err
             WHERE ID_EXECUTION = :v_run;
            DROP TABLE IF EXISTS BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_CIBLE;
            DROP TABLE IF EXISTS BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_COLONNES_CIBLE;
            -- CSV temporaires issus des XLSX
            BEGIN
                rs_conversion := (SELECT DISTINCT STAGE
                                    FROM BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_FICHIERS
                                   WHERE STAGE IS NOT NULL
                                     AND (NOM_FICHIER ILIKE '%.xlsx' OR NOM_FICHIER ILIKE '%.xlsm'));
                FOR c IN rs_conversion DO
                    v_stage_conv := c.STAGE;
                    BEGIN
                        v_sql := 'REMOVE @' || v_stage_conv || '/_conversion_chgt/' || v_run || '/';
                        EXECUTE IMMEDIATE :v_sql;
                    EXCEPTION
                        WHEN OTHER THEN
                            NULL;
                    END;
                END FOR;
            EXCEPTION
                WHEN OTHER THEN
                    NULL;
            END;
            DROP TABLE IF EXISTS BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_FICHIERS;
            DROP TABLE IF EXISTS BD_LEGACY_SDD_C3.BSPOC.TMP_CHGT_CORRESPONDANCE;
            RAISE;
    END;

    -- Échec visible côté Airflow, après avoir tout journalisé
    IF (COALESCE(P_ERREUR_SI_KO, TRUE) AND NOT v_dry AND v_statut IN ('PARTIEL', 'ECHEC')) THEN
        RAISE e_ko;
    END IF;

    RETURN v_resultat;
END;
$$;
