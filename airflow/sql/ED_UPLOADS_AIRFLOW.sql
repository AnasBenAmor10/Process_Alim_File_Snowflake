-- =====================================================================
-- ED_UPLOADS_AIRFLOW : procédures appelées par le DAG Airflow de chargement des fichiers
--
-- Script à part : sql/01 à sql/07 et SP_CHARGER_FICHIERS ne changent pas. À lancer après eux
-- (ou après livrable/ED_UPLOADS_SCRIPT_COMPLET.sql). Rejouable.
--
-- Deux procédures, deux étapes séparées :
--
--   SP_DETECTER_NOUVEAUX_FICHIERS(P_STAGE, P_FORCER)                    -> le contrôle (check)
--       Liste la racine du stage et rend, en texte JSON, les fichiers à charger. Ne charge rien, ne déplace rien.
--
--   SP_LANCER_CHARGEMENT(P_STAGE, P_FICHIERS, P_DRY_RUN, P_ERREUR_SI_KO) -> le lancement
--       Charge les fichiers reçus avec SP_CHARGER_FICHIERS (inchangée), puis archive les fichiers chargés.
--       P_FICHIERS = le JSON rendu par SP_DETECTER_NOUVEAUX_FICHIERS (lancement planifié),
--                    ou des noms de fichiers séparés par des virgules (lancement manuel, sans détection).
--
-- Organisation du stage :
--   @STAGE/                                   fichiers déposés ; un fichier en erreur y reste et il est repris
--   @STAGE/archives/AAAAMMJJ/<id_execution>/  fichiers chargés avec succès
--   @STAGE/_conversion_chgt/                  CSV temporaires des XLSX (existant, ignoré)
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA ED_UPLOADS;

-- Chemin d'archive de chaque fichier (ou ECHEC DEPLACEMENT ...), rempli par SP_LANCER_CHARGEMENT.
-- Colonne ajoutée à la table de log existante (sql/01 n'est pas modifié).
ALTER TABLE ED_UPLOADS.LOG_CHARGEMENT_FICHIER ADD COLUMN IF NOT EXISTS CHEMIN_RANGEMENT VARCHAR(2000);

-- Version précédente (détection et chargement dans une seule procédure) : remplacée par les deux procédures
DROP PROCEDURE IF EXISTS ED_UPLOADS.SP_CHARGER_NOUVEAUX_FICHIERS(VARCHAR, BOOLEAN, BOOLEAN, BOOLEAN);

-- ---------------------------------------------------------------------
-- Texte -> expression régulière qui ne reconnaît que ce texte (pour REMOVE ... PATTERN).
-- Chaque caractère spécial est mis entre crochets ([.] [(] ...). ] ^ et \ deviennent . (n'importe quel
-- caractère) : ils sont rares dans un nom de fichier et l'expression reste ancrée sur le nom complet.
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION FN_CHGT_REGEX_EXACTE(P_TEXTE VARCHAR)
RETURNS VARCHAR
AS
$$
    REPLACE(
        REGEXP_REPLACE(TRANSLATE(P_TEXTE, ']^' || CHR(92), CHR(1) || CHR(1) || CHR(1)),
                       '([.$*+?(){}|[])', '[\\1]'),
        CHR(1), '.')
$$;

-- =====================================================================
-- 1. SP_DETECTER_NOUVEAUX_FICHIERS : quels fichiers charger ?
--
-- Liste le stage (LIST), sans archives/ ni _conversion_chgt/, garde les fichiers qui correspondent à au
-- moins une règle active de META_CHARGEMENT_FICHIER (même correspondance que SP_CHARGER_FICHIERS),
-- puis décide d'après LOG_CHARGEMENT_FICHIER (appels réels, hors simulation) :
--   - jamais chargé avec succès                                      -> fichiers
--   - dernier état en erreur (ERREUR, NON_RECONNU, AMBIGU, ANNULE)   -> fichiers (repris)
--   - déjà chargé, mais redéposé depuis (date de dépôt du fichier postérieure au début de ce chargement)
--                                                                    -> fichiers (nouvelle version)
--   - déjà chargé et pas redéposé (seul le déplacement avait échoué) -> a_archiver (pas rechargé)
-- Les fichiers sans règle ne sont pas touchés (comptés, 20 premiers noms dans fichiers_sans_regle).
--
-- Paramètres :
--   P_STAGE   'BD.SCHEMA.STAGE' (sans @), ou 'BD.SCHEMA.STAGE/dossier' pour ne lire qu'un dossier du stage
--             (ses archives sont alors dans dossier/archives/). Les chemins restent relatifs à la racine du stage.
--   P_FORCER  TRUE = tous les fichiers présents qui ont une règle vont dans fichiers, sans regarder les logs
--
-- Retour : texte JSON (VARCHAR, transmis tel quel par Airflow à SP_LANCER_CHARGEMENT) :
--   {"stage", "dossier", "forcer", "fichiers": [chemins], "a_archiver": [{"fichier", "id_execution"}],
--    "nb_fichiers_stage", "nb_fichiers_a_charger", "nb_fichiers_a_archiver", "nb_fichiers_sans_regle",
--    "fichiers_sans_regle"}
-- =====================================================================
CREATE OR REPLACE PROCEDURE SP_DETECTER_NOUVEAUX_FICHIERS(
    P_STAGE  VARCHAR,
    P_FORCER BOOLEAN DEFAULT FALSE
)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    e_param EXCEPTION (-20003, 'P_STAGE doit valoir BD.SCHEMA.STAGE ou BD.SCHEMA.STAGE/dossier (sans @, dossier en lettres, chiffres, _ - /).');
    e_stage EXCEPTION (-20005, 'SP_DETECTER_NOUVEAUX_FICHIERS : stage introuvable ou non visible par le role (SHOW STAGES).');

    v_forcer      BOOLEAN;
    v_saisie      VARCHAR;
    v_stage       VARCHAR;      -- BD.SCHEMA.STAGE en majuscules (comme dans les logs)
    v_base        VARCHAR;      -- dossier de base avec / final, '' = racine du stage
    v_archives    VARCHAR;
    v_nb_stages   INTEGER;
    v_type_stage  VARCHAR;
    v_url         VARCHAR;
    v_sql         VARCHAR;
    v_resultat    VARIANT;
BEGIN
    v_forcer := COALESCE(P_FORCER, FALSE);

    -- P_STAGE : BD.SCHEMA.STAGE[/dossier]
    v_saisie := TRIM(LTRIM(TRIM(COALESCE(P_STAGE, '')), '@'));
    v_stage  := UPPER(SPLIT_PART(v_saisie, '/', 1));
    v_base   := TRIM(SUBSTR(v_saisie, LENGTH(SPLIT_PART(v_saisie, '/', 1)) + 2), '/');
    IF (NOT REGEXP_LIKE(v_stage, '[A-Z0-9_$]+[.][A-Z0-9_$]+[.][A-Z0-9_$]+')
        OR NOT REGEXP_LIKE(v_base, '[A-Za-z0-9_/-]*') OR CONTAINS(v_base, '//')) THEN
        RAISE e_param;
    END IF;
    v_base     := IFF(v_base = '', '', v_base || '/');
    v_archives := v_base || 'archives/';

    BEGIN
        -- Type du stage : LIST rend 'nom_du_stage/chemin' (interne) ou l'URL complète 's3://.../chemin' (externe)
        v_sql := 'SHOW STAGES LIKE ' || ED_UPLOADS.FN_CHGT_LITTERAL(SPLIT_PART(v_stage, '.', 3))
              || ' IN SCHEMA ' || SPLIT_PART(v_stage, '.', 1) || '.' || SPLIT_PART(v_stage, '.', 2);
        EXECUTE IMMEDIATE :v_sql;
        SELECT COUNT(*), MAX("type"), MAX("url")
          INTO :v_nb_stages, :v_type_stage, :v_url
          FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
         WHERE UPPER("name") = SPLIT_PART(:v_stage, '.', 3);
        IF (v_nb_stages <> 1) THEN
            RAISE e_stage;
        END IF;
        v_url := IFF(STARTSWITH(UPPER(v_type_stage), 'EXTERNAL'), RTRIM(TRIM(v_url), '/') || '/', NULL);

        -- Contenu du stage (ou du dossier de base)
        v_sql := 'LIST @' || v_stage || IFF(v_base = '', '', '/' || v_base);
        EXECUTE IMMEDIATE :v_sql;
        CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_DET_LISTE AS
            SELECT x.*,
                   -- Exclus : archives, CSV temporaires des XLSX, marqueurs de dossier, chemin non interprété
                   (NOM_FICHIER IS NULL
                    OR NOT STARTSWITH(NOM_FICHIER, :v_base)
                    OR STARTSWITH(NOM_FICHIER, :v_archives)
                    OR REGEXP_LIKE(NOM_FICHIER, '(.*/)?_conversion_chgt/.*')
                    OR ENDSWITH(NOM_FICHIER, '/')) AS EXCLU
              FROM (SELECT IFF(:v_url IS NULL,
                               SUBSTR("name", POSITION('/' IN "name") + 1),
                               IFF(STARTSWITH(LOWER("name"), LOWER(:v_url)), SUBSTR("name", LENGTH(:v_url) + 1), NULL))
                                AS NOM_FICHIER,
                           -- LIST : 'Wed, 25 Dec 2026 10:00:00 GMT' -> heure de Paris, comme les dates des logs
                           CONVERT_TIMEZONE('UTC', 'Europe/Paris',
                               TRY_TO_TIMESTAMP_NTZ(REPLACE("last_modified", ' GMT', ''), 'DY, DD MON YYYY HH24:MI:SS')) AS DT_DEPOT
                      FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))) x;

        -- Règle de chaque fichier et décision d'après les logs
        CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_DET_FICHIERS AS
            WITH F AS (
                SELECT l.NOM_FICHIER, l.DT_DEPOT, COUNT(r.ID_REGLE) AS NB_REGLES
                  FROM ED_UPLOADS.TMP_CHGT_DET_LISTE l
                  LEFT JOIN ED_UPLOADS.META_CHARGEMENT_FICHIER r
                         ON COALESCE(r.ACTIF, TRUE)
                        AND UPPER(LTRIM(TRIM(r.NOM_STAGE), '@')) = :v_stage
                        AND REGEXP_LIKE(l.NOM_FICHIER, r.PATTERN_FICHIER)
                 WHERE NOT l.EXCLU
                 GROUP BY l.NOM_FICHIER, l.DT_DEPOT
            ),
            -- Dernier chargement réussi de chaque fichier (appel réel)
            OK AS (
                SELECT NOM_FICHIER, ID_EXECUTION, DT_DEBUT
                  FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER
                 WHERE STAGE = :v_stage
                   AND STATUT IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT')
                   AND NOT COALESCE(MODE_SIMULATION, FALSE)
                QUALIFY ROW_NUMBER() OVER (PARTITION BY NOM_FICHIER ORDER BY DT_DEBUT DESC) = 1
            )
            SELECT F.NOM_FICHIER, OK.ID_EXECUTION AS ID_EXECUTION_OK,
                   CASE WHEN F.NB_REGLES = 0 THEN 'SANS_REGLE'
                        -- Chargé avec succès et pas redéposé depuis : seulement l'archivage à reprendre (sauf forçage)
                        WHEN NOT :v_forcer AND OK.DT_DEBUT IS NOT NULL AND F.DT_DEPOT IS NOT NULL
                             AND F.DT_DEPOT <= OK.DT_DEBUT THEN 'A_ARCHIVER'
                        ELSE 'A_CHARGER'
                   END AS DECISION
              FROM F
              LEFT JOIN OK ON OK.NOM_FICHIER = F.NOM_FICHIER;

        SELECT OBJECT_CONSTRUCT(
                   'stage', :v_stage, 'dossier', :v_base, 'forcer', :v_forcer,
                   'fichiers', ARRAY_AGG(IFF(DECISION = 'A_CHARGER', NOM_FICHIER, NULL)) WITHIN GROUP (ORDER BY NOM_FICHIER),
                   'a_archiver', ARRAY_AGG(IFF(DECISION = 'A_ARCHIVER',
                                               OBJECT_CONSTRUCT('fichier', NOM_FICHIER, 'id_execution', ID_EXECUTION_OK),
                                               NULL)) WITHIN GROUP (ORDER BY NOM_FICHIER),
                   'nb_fichiers_stage', COUNT(*),
                   'nb_fichiers_a_charger', COUNT_IF(DECISION = 'A_CHARGER'),
                   'nb_fichiers_a_archiver', COUNT_IF(DECISION = 'A_ARCHIVER'),
                   'nb_fichiers_sans_regle', COUNT_IF(DECISION = 'SANS_REGLE'),
                   'fichiers_sans_regle', ARRAY_SLICE(ARRAY_AGG(IFF(DECISION = 'SANS_REGLE', NOM_FICHIER, NULL))
                                                      WITHIN GROUP (ORDER BY NOM_FICHIER), 0, 20))
          INTO :v_resultat
          FROM ED_UPLOADS.TMP_CHGT_DET_FICHIERS;

        DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_DET_LISTE;
        DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_DET_FICHIERS;
    EXCEPTION
        WHEN OTHER THEN
            DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_DET_LISTE;
            DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_DET_FICHIERS;
            RAISE;
    END;

    RETURN TO_JSON(v_resultat);
END;
$$;

-- =====================================================================
-- 2. SP_LANCER_CHARGEMENT : charger les fichiers reçus, puis archiver ceux qui sont chargés
--
-- P_FICHIERS, au choix :
--   - le JSON rendu par SP_DETECTER_NOUVEAUX_FICHIERS (objet avec "fichiers" et "a_archiver") ;
--   - des noms de fichiers séparés par des virgules, points-virgules ou retours à la ligne, relatifs à la racine
--     du stage ('clients_20261225.csv, budget/budget_2026_12.xlsx') ou complets ('@BD.SCHEMA.STAGE/...') :
--     lancement manuel, aucune détection, les fichiers sont chargés même s'ils l'ont déjà été ;
--     un fichier d'archives/ peut être rechargé ainsi (il reste alors où il est) ;
--   - un tableau JSON de noms ;
--   - vide ou NULL : rien à faire (AUCUN_FICHIER).
--
-- Déroulé : SP_CHARGER_FICHIERS (inchangée) avec la liste, P_FORCER = TRUE (la détection, ou la demande
-- explicite, a déjà décidé ce qui doit être chargé, mode APPEND compris) ; puis, hors simulation, chaque fichier
-- CHARGE ou CHARGE_AVEC_AVERTISSEMENT, et chaque fichier de "a_archiver", est copié dans
-- archives/AAAAMMJJ/<id_execution>/ (COPY FILES) puis supprimé (REMOVE). Un fichier en erreur reste où il est.
-- Le chemin d'archive (ou l'échec du déplacement) est noté dans LOG_CHARGEMENT_FICHIER.CHEMIN_RANGEMENT.
--
-- Autres paramètres :
--   P_STAGE        le même que pour la détection ('BD.SCHEMA.STAGE' ou 'BD.SCHEMA.STAGE/dossier')
--   P_DRY_RUN      TRUE = simulation : contrôles complets, aucune table écrite, aucun fichier déplacé
--   P_ERREUR_SI_KO TRUE = exception -20001 si un fichier est en erreur, -20004 si un déplacement a échoué
--                  (la tâche Airflow échoue, tout est déjà journalisé)
--
-- Retour : VARIANT {statut, id_execution, mode (DETECTION | MANUEL), nb_fichiers_a_charger, nb_fichiers_charges,
--                   nb_fichiers_en_erreur, nb_fichiers_annules, nb_fichiers_archives, nb_deplacements_ko, ...,
--                   chargement: <JSON de SP_CHARGER_FICHIERS>}
-- =====================================================================
CREATE OR REPLACE PROCEDURE SP_LANCER_CHARGEMENT(
    P_STAGE        VARCHAR,
    P_FICHIERS     VARCHAR,
    P_DRY_RUN      BOOLEAN DEFAULT FALSE,
    P_ERREUR_SI_KO BOOLEAN DEFAULT TRUE
)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    e_ko          EXCEPTION (-20001, 'SP_LANCER_CHARGEMENT : au moins un fichier en erreur (laisse en place, repris au prochain passage). Voir V_CHARGEMENT_EXECUTION, LOG_CHARGEMENT_FICHIER et LOG_CHARGEMENT_ERREUR (derniere execution).');
    e_param       EXCEPTION (-20003, 'P_STAGE doit valoir BD.SCHEMA.STAGE ou BD.SCHEMA.STAGE/dossier (sans @, dossier en lettres, chiffres, _ - /).');
    e_deplacement EXCEPTION (-20004, 'SP_LANCER_CHARGEMENT : fichiers charges, mais au moins un deplacement vers archives/ en echec. Voir LOG_CHARGEMENT_FICHIER.CHEMIN_RANGEMENT (derniere execution).');
    e_fichier     EXCEPTION (-20006, 'SP_LANCER_CHARGEMENT : un fichier demande est sur un autre stage que P_STAGE (donner des chemins relatifs au stage, ou @P_STAGE/chemin).');

    v_dry         BOOLEAN;
    v_saisie      VARCHAR;
    v_stage       VARCHAR;
    v_base        VARCHAR;
    v_archives    VARCHAR;
    v_texte       VARCHAR;
    v_json        VARIANT;
    v_det_charger VARIANT;      -- JSON de la détection : "fichiers"
    v_det_archive VARIANT;      -- JSON de la détection : "a_archiver"
    v_tableau     VARIANT;      -- tableau JSON de noms
    v_noms        VARCHAR;      -- noms séparés par des virgules
    v_mode        VARCHAR;
    v_nb_autres   INTEGER;
    v_sql         VARCHAR;
    v_err         VARCHAR;
    v_jour        VARCHAR;

    v_liste       ARRAY;
    v_res         VARIANT;
    v_run         VARCHAR;

    -- Fichier en cours de déplacement
    v_fichier     VARCHAR;
    v_id_rang     VARCHAR;      -- appel dont le fichier est issu (archives/AAAAMMJJ/<id>/)
    v_relatif     VARCHAR;      -- chemin sous v_base
    v_dossier     VARCHAR;      -- dossier d'archive (sous la racine du stage, / final)
    v_nb_meme     INTEGER;
    v_nb_suppr    INTEGER;
    v_chemin      VARCHAR;

    -- Bilan
    v_nb_a_charg  INTEGER DEFAULT 0;
    v_nb_a_arch   INTEGER DEFAULT 0;
    v_nb_charges  INTEGER DEFAULT 0;
    v_nb_erreur   INTEGER DEFAULT 0;
    v_nb_annules  INTEGER DEFAULT 0;
    v_nb_avert    INTEGER DEFAULT 0;
    v_nb_lignes   INTEGER DEFAULT 0;
    v_nb_archives INTEGER DEFAULT 0;
    v_nb_depl_ko  INTEGER DEFAULT 0;
    v_statut      VARCHAR;
    v_resultat    VARIANT;

    rs_deplacer   RESULTSET;
BEGIN
    v_dry := COALESCE(P_DRY_RUN, FALSE);

    -- P_STAGE : BD.SCHEMA.STAGE[/dossier]
    v_saisie := TRIM(LTRIM(TRIM(COALESCE(P_STAGE, '')), '@'));
    v_stage  := UPPER(SPLIT_PART(v_saisie, '/', 1));
    v_base   := TRIM(SUBSTR(v_saisie, LENGTH(SPLIT_PART(v_saisie, '/', 1)) + 2), '/');
    IF (NOT REGEXP_LIKE(v_stage, '[A-Z0-9_$]+[.][A-Z0-9_$]+[.][A-Z0-9_$]+')
        OR NOT REGEXP_LIKE(v_base, '[A-Za-z0-9_/-]*') OR CONTAINS(v_base, '//')) THEN
        RAISE e_param;
    END IF;
    v_base     := IFF(v_base = '', '', v_base || '/');
    v_archives := v_base || 'archives/';

    -- -----------------------------------------------------------------
    -- 1. Fichiers reçus : JSON de la détection, tableau JSON, ou noms séparés par des virgules
    -- -----------------------------------------------------------------
    v_texte := TRIM(COALESCE(P_FICHIERS, ''));
    v_json  := TRY_PARSE_JSON(v_texte);
    IF (IS_OBJECT(v_json)) THEN
        v_mode        := 'DETECTION';
        v_det_charger := v_json:fichiers;
        v_det_archive := v_json:a_archiver;
    ELSEIF (IS_ARRAY(v_json)) THEN
        v_mode    := 'MANUEL';
        v_tableau := v_json;
    ELSE
        v_mode := 'MANUEL';
        v_noms := TRANSLATE(v_texte, ';' || CHR(13) || CHR(10), ',,,');
    END IF;

    BEGIN
        CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_LANCER AS
            WITH BRUT AS (
                SELECT f.VALUE::VARCHAR AS SAISIE, 'A_CHARGER' AS DECISION, CAST(NULL AS VARCHAR) AS ID_EXECUTION_OK
                  FROM TABLE(FLATTEN(INPUT => :v_det_charger)) f
                UNION ALL
                SELECT f.VALUE:fichier::VARCHAR, 'A_ARCHIVER', f.VALUE:id_execution::VARCHAR
                  FROM TABLE(FLATTEN(INPUT => :v_det_archive)) f
                UNION ALL
                SELECT f.VALUE::VARCHAR, 'A_CHARGER', NULL
                  FROM TABLE(FLATTEN(INPUT => :v_tableau)) f
                UNION ALL
                SELECT s.VALUE::VARCHAR, 'A_CHARGER', NULL
                  FROM TABLE(SPLIT_TO_TABLE(COALESCE(:v_noms, ''), ',')) s
            ),
            N AS (
                SELECT TRIM(SAISIE) AS SAISIE, DECISION, ID_EXECUTION_OK,
                       -- '@BD.SCHEMA.STAGE/chemin' -> stage + chemin ; 'chemin' -> P_STAGE + chemin
                       IFF(STARTSWITH(TRIM(SAISIE), '@'), UPPER(SPLIT_PART(LTRIM(TRIM(SAISIE), '@'), '/', 1)), :v_stage) AS STAGE_SAISI,
                       LTRIM(IFF(STARTSWITH(TRIM(SAISIE), '@'),
                                 SUBSTR(LTRIM(TRIM(SAISIE), '@'), LENGTH(SPLIT_PART(LTRIM(TRIM(SAISIE), '@'), '/', 1)) + 2),
                                 TRIM(SAISIE)), '/') AS NOM_FICHIER
                  FROM BRUT
                 WHERE NULLIF(TRIM(SAISIE), '') IS NOT NULL
            )
            SELECT NOM_FICHIER, STAGE_SAISI,
                   -- un même fichier demandé deux fois n'est traité qu'une fois (à charger l'emporte)
                   IFF(COUNT_IF(DECISION = 'A_CHARGER') > 0, 'A_CHARGER', 'A_ARCHIVER') AS DECISION,
                   MAX(ID_EXECUTION_OK)      AS ID_EXECUTION_OK,
                   CAST(NULL AS VARCHAR(30)) AS STATUT_FINAL,
                   CAST(NULL AS VARCHAR(36)) AS ID_EXECUTION_FINAL
              FROM N
             WHERE NOM_FICHIER <> ''
             GROUP BY NOM_FICHIER, STAGE_SAISI;

        SELECT COUNT_IF(STAGE_SAISI <> :v_stage), COUNT_IF(DECISION = 'A_CHARGER'), COUNT_IF(DECISION = 'A_ARCHIVER')
          INTO :v_nb_autres, :v_nb_a_charg, :v_nb_a_arch
          FROM ED_UPLOADS.TMP_CHGT_LANCER;
        IF (v_nb_autres > 0) THEN
            RAISE e_fichier;
        END IF;

        -- -------------------------------------------------------------
        -- 2. Chargement : SP_CHARGER_FICHIERS, inchangée
        --    P_ERREUR_SI_KO = FALSE pour toujours recevoir son JSON (l'erreur est levée plus bas, après l'archivage)
        --    P_FORCER = TRUE : la détection ou la demande manuelle a déjà décidé quoi charger (APPEND compris)
        -- -------------------------------------------------------------
        IF (v_nb_a_charg > 0) THEN
            SELECT ARRAY_AGG('@' || :v_stage || '/' || NOM_FICHIER) WITHIN GROUP (ORDER BY NOM_FICHIER)
              INTO :v_liste
              FROM ED_UPLOADS.TMP_CHGT_LANCER
             WHERE DECISION = 'A_CHARGER';
            CALL ED_UPLOADS.SP_CHARGER_FICHIERS(:v_liste, NULL, :v_dry, FALSE, TRUE);
            SELECT $1 INTO :v_res FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
            v_run := v_res:id_execution::VARCHAR;

            UPDATE ED_UPLOADS.TMP_CHGT_LANCER t
               SET STATUT_FINAL = l.STATUT, ID_EXECUTION_FINAL = l.ID_EXECUTION
              FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER l
             WHERE l.ID_EXECUTION = :v_run AND l.STAGE = :v_stage AND l.NOM_FICHIER = t.NOM_FICHIER
               AND t.DECISION = 'A_CHARGER';
        END IF;

        -- -------------------------------------------------------------
        -- 3. Archivage (jamais en simulation) : COPY FILES puis REMOVE
        --    Seuls les fichiers du dossier traité sont déplacés (pas ceux déjà dans archives/ ou _conversion_chgt/)
        -- -------------------------------------------------------------
        IF (NOT v_dry) THEN
            v_jour := TO_CHAR(ED_UPLOADS.FN_CHGT_MAINTENANT(), 'YYYYMMDD');
            rs_deplacer := (SELECT NOM_FICHIER,
                                   IFF(DECISION = 'A_ARCHIVER', ID_EXECUTION_OK, ID_EXECUTION_FINAL) AS ID_EXECUTION_RANGEMENT
                              FROM ED_UPLOADS.TMP_CHGT_LANCER
                             WHERE (DECISION = 'A_ARCHIVER'
                                    OR (DECISION = 'A_CHARGER' AND STATUT_FINAL IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT')))
                               AND STARTSWITH(NOM_FICHIER, :v_base)
                               AND NOT STARTSWITH(NOM_FICHIER, :v_archives)
                               AND NOT REGEXP_LIKE(NOM_FICHIER, '(.*/)?_conversion_chgt/.*')
                             ORDER BY NOM_FICHIER);
            FOR d IN rs_deplacer DO
                v_fichier := d.NOM_FICHIER;
                v_id_rang := COALESCE(d.ID_EXECUTION_RANGEMENT, 'sans_id');
                v_relatif := SUBSTR(v_fichier, LENGTH(v_base) + 1);
                v_dossier := v_archives || v_jour || '/' || v_id_rang || '/';
                v_chemin  := NULL;
                BEGIN
                    -- Objets du stage dont le chemin commence comme celui du fichier (REMOVE @stage/chemin les supprimerait tous)
                    v_sql := 'LIST ' || ED_UPLOADS.FN_CHGT_LITTERAL('@' || v_stage || '/' || v_fichier);
                    EXECUTE IMMEDIATE :v_sql;
                    SELECT COUNT(*) INTO :v_nb_meme FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

                    v_sql := 'COPY FILES INTO @' || v_stage || '/' || v_dossier
                          || ' FROM @' || v_stage || IFF(v_base = '', '', '/' || RTRIM(v_base, '/'))
                          || ' FILES = (' || ED_UPLOADS.FN_CHGT_LITTERAL(v_relatif) || ')';
                    EXECUTE IMMEDIATE :v_sql;

                    IF (v_nb_meme > 1) THEN
                        -- ex. clients.csv et clients.csv.old : suppression par expression exacte
                        v_sql := 'REMOVE @' || v_stage || IFF(v_base = '', '', '/' || RTRIM(v_base, '/'))
                              || ' PATTERN = ' || ED_UPLOADS.FN_CHGT_LITTERAL('(.*/)?' || ED_UPLOADS.FN_CHGT_REGEX_EXACTE(v_fichier));
                    ELSE
                        v_sql := 'REMOVE ' || ED_UPLOADS.FN_CHGT_LITTERAL('@' || v_stage || '/' || v_fichier);
                    END IF;
                    EXECUTE IMMEDIATE :v_sql;
                    SELECT COUNT(*) INTO :v_nb_suppr FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

                    IF (v_nb_suppr = 1) THEN
                        v_chemin := '@' || v_stage || '/' || v_dossier || v_relatif;
                        v_nb_archives := v_nb_archives + 1;
                    ELSE
                        v_chemin := 'ECHEC DEPLACEMENT : copie dans @' || v_stage || '/' || v_dossier || ', mais '
                                 || v_nb_suppr || ' fichier(s) supprime(s) au lieu de 1';
                        v_nb_depl_ko := v_nb_depl_ko + 1;
                    END IF;
                EXCEPTION
                    WHEN OTHER THEN
                        v_err := SQLERRM;
                        v_chemin := LEFT('ECHEC DEPLACEMENT vers @' || v_stage || '/' || v_dossier || ' : ' || v_err, 2000);
                        v_nb_depl_ko := v_nb_depl_ko + 1;
                END;

                UPDATE ED_UPLOADS.LOG_CHARGEMENT_FICHIER
                   SET CHEMIN_RANGEMENT = :v_chemin
                 WHERE ID_EXECUTION = :v_id_rang AND STAGE = :v_stage AND NOM_FICHIER = :v_fichier;
            END FOR;
        END IF;

        -- -------------------------------------------------------------
        -- 4. Bilan
        -- -------------------------------------------------------------
        SELECT COUNT_IF(STATUT_FINAL IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT')),
               COUNT_IF(STATUT_FINAL IN ('ERREUR', 'NON_RECONNU', 'AMBIGU')),
               COUNT_IF(STATUT_FINAL = 'ANNULE')
          INTO :v_nb_charges, :v_nb_erreur, :v_nb_annules
          FROM ED_UPLOADS.TMP_CHGT_LANCER
         WHERE DECISION = 'A_CHARGER';
        v_nb_avert  := COALESCE(v_res:nb_avertissements::INTEGER, 0);
        v_nb_lignes := COALESCE(v_res:nb_lignes_chargees::INTEGER, 0);

        IF (v_nb_a_charg = 0 AND v_nb_a_arch = 0) THEN
            v_statut := 'AUCUN_FICHIER';
        ELSEIF (v_dry) THEN
            v_statut := COALESCE(v_res:statut::VARCHAR, 'SIMULATION_OK');
        ELSEIF (v_nb_erreur + v_nb_annules = 0) THEN
            v_statut := IFF(v_nb_avert > 0 OR v_nb_depl_ko > 0, 'SUCCES_AVEC_AVERTISSEMENTS', 'SUCCES');
        ELSEIF (v_nb_charges > 0) THEN
            v_statut := 'PARTIEL';
        ELSE
            v_statut := 'ECHEC';
        END IF;

        v_resultat := OBJECT_CONSTRUCT(
            'statut', v_statut, 'simulation', v_dry, 'mode', v_mode,
            'stage', v_stage, 'dossier', v_base,
            'id_execution', v_run,
            'nb_fichiers_a_charger', v_nb_a_charg,
            'nb_fichiers_charges', v_nb_charges,
            'nb_fichiers_en_erreur', v_nb_erreur,
            'nb_fichiers_annules', v_nb_annules,
            'nb_fichiers_a_archiver_seulement', v_nb_a_arch,
            'nb_fichiers_archives', v_nb_archives,
            'nb_deplacements_ko', v_nb_depl_ko,
            'nb_avertissements', v_nb_avert,
            'nb_lignes_chargees', v_nb_lignes,
            'detection', IFF(IS_OBJECT(v_json),
                             OBJECT_CONSTRUCT('nb_fichiers_stage', v_json:nb_fichiers_stage,
                                              'nb_fichiers_sans_regle', v_json:nb_fichiers_sans_regle,
                                              'fichiers_sans_regle', v_json:fichiers_sans_regle), NULL),
            'chargement', v_res);

        DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_LANCER;
    EXCEPTION
        WHEN OTHER THEN
            -- Erreur inattendue : table de session supprimée, erreur relancée (visible côté Airflow).
            -- Les fichiers restent en place et seront repris.
            DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_LANCER;
            RAISE;
    END;

    -- Échec visible côté Airflow, après chargement, journalisation et archivage
    IF (COALESCE(P_ERREUR_SI_KO, TRUE) AND NOT v_dry) THEN
        IF (v_statut IN ('PARTIEL', 'ECHEC')) THEN
            RAISE e_ko;
        ELSEIF (v_nb_depl_ko > 0) THEN
            RAISE e_deplacement;
        END IF;
    END IF;

    RETURN v_resultat;
END;
$$;
