-- =====================================================================
-- ED_UPLOADS_AIRFLOW : procédures appelées par le DAG Airflow de chargement des fichiers
--
-- Script à part : sql/01 à sql/07 et SP_CHARGER_FICHIERS ne changent pas. À lancer après eux
-- (ou après livrable/ED_UPLOADS_SCRIPT_COMPLET.sql). Rejouable.
--
-- Trois procédures, une par étape du DAG :
--
--   SP_DETECTER_NOUVEAUX_FICHIERS(P_STAGE, P_FORCER)                    -> le contrôle (check)
--       Liste le stage et rend, en texte JSON, les fichiers à charger et ceux à archiver seulement.
--       Ne charge rien, ne déplace rien.
--
--   SP_LANCER_CHARGEMENT(P_STAGE, P_FICHIERS, P_DRY_RUN, P_ERREUR_SI_KO) -> le chargement
--       Charge les fichiers reçus avec SP_CHARGER_FICHIERS (inchangée) et rend le plan d'archivage :
--       pour chaque fichier chargé avec succès, les paramètres de l'appel à SP_ARCHIVE_LOT.
--       Ne déplace aucun fichier : l'archivage est fait ensuite par le DAG, avec SP_ARCHIVE_LOT.
--
--   SP_BILAN_TRAITEMENT(P_STAGE, P_CHARGEMENT, P_ARCHIVAGES, P_ERREUR_SI_KO) -> le bilan
--       Note dans LOG_CHARGEMENT_FICHIER.CHEMIN_RANGEMENT le résultat de l'archivage de chaque fichier,
--       et fait échouer la tâche Airflow s'il reste un fichier en erreur ou un archivage en échec.
--
-- Archivage : BD_ADM_OPS_TRV_HPRD.SH_PLATFORM_ARCHIVE_C1.SP_ARCHIVE_LOT (procédure existante, non modifiée),
-- mode DEPLACE, un appel par fichier : copie, vérification (présence + taille), puis seulement suppression de la source.
--
-- Organisation du stage :
--   @STAGE/                                   fichiers déposés ; un fichier en erreur y reste
--   @STAGE/archives/AAAAMMJJ/<id_execution>/  fichiers chargés avec succès (déplacés par SP_ARCHIVE_LOT)
--   @STAGE/_conversion_chgt/                  CSV temporaires des XLSX (existant, ignoré)
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA ED_UPLOADS;

-- Colonnes ajoutées à la table de log existante (sql/01 n'est pas modifié) :
--   CHEMIN_RANGEMENT      chemin d'archive du fichier, ou ECHEC ARCHIVAGE ..., ou NON ARCHIVE ... (SP_BILAN_TRAITEMENT)
--   TAILLE_FICHIER_DEPOT  taille du fichier sur le stage au moment du chargement (LIST "size")       (SP_LANCER_CHARGEMENT)
--   DT_DEPOT_FICHIER      date de dépôt du fichier au moment du chargement (LIST "last_modified", heure de Paris)
-- Nom + taille + date de dépôt identiques au dernier essai = même fichier (pas redéposé).
ALTER TABLE ED_UPLOADS.LOG_CHARGEMENT_FICHIER ADD COLUMN IF NOT EXISTS CHEMIN_RANGEMENT VARCHAR(2000);
ALTER TABLE ED_UPLOADS.LOG_CHARGEMENT_FICHIER ADD COLUMN IF NOT EXISTS TAILLE_FICHIER_DEPOT NUMBER(38,0);
ALTER TABLE ED_UPLOADS.LOG_CHARGEMENT_FICHIER ADD COLUMN IF NOT EXISTS DT_DEPOT_FICHIER TIMESTAMP_NTZ;

-- Version précédente (détection et chargement dans une seule procédure) : remplacée
DROP PROCEDURE IF EXISTS ED_UPLOADS.SP_CHARGER_NOUVEAUX_FICHIERS(VARCHAR, BOOLEAN, BOOLEAN, BOOLEAN);

-- ---------------------------------------------------------------------
-- Texte -> expression régulière qui ne reconnaît que ce texte (motif de SP_ARCHIVE_LOT).
-- Chaque caractère spécial est mis entre crochets ([.] [(] ...), sans antislash (comme _rx de SP_ARCHIVE_LOT).
-- ] ^ et \ deviennent . (n'importe quel caractère) : ils ne passent de toute façon pas le contrôle de nom de SP_ARCHIVE_LOT.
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
-- 0. SP_CHGT_LISTER_STAGE : contenu du stage dans la table de session TMP_CHGT_LISTE_STAGE
--    (utilisée par la détection et par le chargement ; procédure interne, pas appelée par le DAG)
--
-- P_STAGE 'BD.SCHEMA.STAGE' (majuscules, déjà contrôlé), P_BASE dossier de base avec / final ('' = racine).
-- Colonnes : NOM_FICHIER (chemin relatif à la racine du stage), TAILLE, DT_DEPOT (heure de Paris), EXCLU
-- (archives/, _conversion_chgt/, marqueurs de dossier, chemin hors du dossier de base ou non interprété).
-- =====================================================================
CREATE OR REPLACE PROCEDURE SP_CHGT_LISTER_STAGE(
    P_STAGE VARCHAR,
    P_BASE  VARCHAR
)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    e_stage EXCEPTION (-20005, 'Stage introuvable ou non visible par le role (SHOW STAGES).');

    v_base       VARCHAR;
    v_archives   VARCHAR;
    v_nb_stages  INTEGER;
    v_type_stage VARCHAR;
    v_url        VARCHAR;
    v_sql        VARCHAR;
BEGIN
    v_base     := COALESCE(P_BASE, '');
    v_archives := v_base || 'archives/';

    -- Type du stage : LIST rend 'nom_du_stage/chemin' (interne) ou l'URL complète 's3://.../chemin' (externe)
    v_sql := 'SHOW STAGES LIKE ' || ED_UPLOADS.FN_CHGT_LITTERAL(SPLIT_PART(P_STAGE, '.', 3))
          || ' IN SCHEMA ' || SPLIT_PART(P_STAGE, '.', 1) || '.' || SPLIT_PART(P_STAGE, '.', 2);
    EXECUTE IMMEDIATE :v_sql;
    SELECT COUNT(*), MAX("type"), MAX("url")
      INTO :v_nb_stages, :v_type_stage, :v_url
      FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
     WHERE UPPER("name") = SPLIT_PART(:P_STAGE, '.', 3);
    IF (v_nb_stages <> 1) THEN
        RAISE e_stage;
    END IF;
    v_url := IFF(STARTSWITH(UPPER(v_type_stage), 'EXTERNAL'), RTRIM(TRIM(v_url), '/') || '/', NULL);

    v_sql := 'LIST @' || P_STAGE || IFF(v_base = '', '', '/' || v_base);
    EXECUTE IMMEDIATE :v_sql;
    CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_LISTE_STAGE AS
        SELECT x.NOM_FICHIER, x.TAILLE, x.DT_DEPOT,
               (x.NOM_FICHIER IS NULL
                OR NOT STARTSWITH(x.NOM_FICHIER, :v_base)
                OR STARTSWITH(x.NOM_FICHIER, :v_archives)
                OR REGEXP_LIKE(x.NOM_FICHIER, '(.*/)?_conversion_chgt/.*')
                OR ENDSWITH(x.NOM_FICHIER, '/')) AS EXCLU
          FROM (SELECT IFF(:v_url IS NULL,
                           SUBSTR("name", POSITION('/' IN "name") + 1),
                           IFF(STARTSWITH(LOWER("name"), LOWER(:v_url)), SUBSTR("name", LENGTH(:v_url) + 1), NULL))
                            AS NOM_FICHIER,
                       "size"::NUMBER(38,0) AS TAILLE,
                       -- 'Wed, 25 Dec 2026 10:00:00 GMT' -> heure de Paris, comme les dates des logs
                       CONVERT_TIMEZONE('UTC', 'Europe/Paris',
                           TRY_TO_TIMESTAMP_NTZ(REPLACE("last_modified", ' GMT', ''), 'DY, DD MON YYYY HH24:MI:SS')) AS DT_DEPOT
                  FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))) x;

    RETURN 'OK';
END;
$$;

-- =====================================================================
-- 1. SP_DETECTER_NOUVEAUX_FICHIERS : quels fichiers charger ?
--
-- Liste le stage (sans archives/ ni _conversion_chgt/), garde les fichiers qui correspondent à au moins une règle
-- active de META_CHARGEMENT_FICHIER (même correspondance que SP_CHARGER_FICHIERS), puis décide d'après le dernier
-- essai réel (hors simulation) de chaque fichier dans LOG_CHARGEMENT_FICHIER :
--   - jamais essayé                                              -> fichiers
--   - dernier essai CHARGE / CHARGE_AVEC_AVERTISSEMENT, même fichier (pas redéposé)
--                                                                -> a_archiver (seul l'archivage avait échoué)
--     sauf si l'archivage est impossible (CHEMIN_RANGEMENT 'NON ARCHIVE ...') -> laissé en place
--   - dernier essai ERREUR / NON_RECONNU / AMBIGU, même fichier  -> ignoré (pas rechargé en boucle)
--   - dernier essai ANNULE (annulé à cause d'un autre fichier)   -> fichiers (repris)
--   - redéposé depuis le dernier essai (taille ou date de dépôt différente) -> fichiers (nouvelle version)
-- « Même fichier » : même nom, même taille et même date de dépôt que lors du dernier essai
-- (TAILLE_FICHIER_DEPOT, DT_DEPOT_FICHIER). Pour les essais faits avant ces colonnes : date de dépôt antérieure au
-- début de l'essai.
-- Les fichiers sans règle ne sont pas touchés (comptés, 20 premiers noms dans fichiers_sans_regle).
--
-- Paramètres :
--   P_STAGE          'BD.SCHEMA.STAGE' (sans @), ou 'BD.SCHEMA.STAGE/dossier' pour ne lire qu'un dossier du stage
--                    (ses archives sont alors dans dossier/archives/). Les chemins restent relatifs à la racine du stage.
--   P_FORCER         TRUE = tous les fichiers présents qui ont une règle vont dans fichiers, sans regarder les logs
--
-- Retour : texte JSON (VARCHAR, transmis tel quel par Airflow à SP_LANCER_CHARGEMENT) :
--   {"stage", "dossier", "forcer", "a_traiter",
--    "fichiers": [chemins], "a_archiver": [{"fichier", "id_execution"}],
--    "nb_fichiers_stage", "nb_fichiers_a_charger", "nb_fichiers_a_archiver", "nb_fichiers_en_erreur_inchanges", "fichiers_en_erreur_inchanges", "nb_fichiers_non_archivables",
--    "nb_fichiers_sans_regle", "fichiers_sans_regle"}
-- =====================================================================
CREATE OR REPLACE PROCEDURE SP_DETECTER_NOUVEAUX_FICHIERS(
    P_STAGE         VARCHAR,
    P_FORCER BOOLEAN DEFAULT FALSE
)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    e_param EXCEPTION (-20003, 'P_STAGE doit valoir BD.SCHEMA.STAGE ou BD.SCHEMA.STAGE/dossier (sans @, dossier en lettres, chiffres, _ - /).');

    v_forcer      BOOLEAN;
    v_saisie      VARCHAR;
    v_stage       VARCHAR;      -- BD.SCHEMA.STAGE en majuscules (comme dans les logs)
    v_base        VARCHAR;      -- dossier de base avec / final, '' = racine du stage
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
    v_base := IFF(v_base = '', '', v_base || '/');

    BEGIN
        CALL ED_UPLOADS.SP_CHGT_LISTER_STAGE(:v_stage, :v_base);

        -- Règle de chaque fichier et décision d'après le dernier essai
        CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_DET_FICHIERS AS
            WITH F AS (
                SELECT l.NOM_FICHIER, l.TAILLE, l.DT_DEPOT, COUNT(r.ID_REGLE) AS NB_REGLES
                  FROM ED_UPLOADS.TMP_CHGT_LISTE_STAGE l
                  LEFT JOIN ED_UPLOADS.META_CHARGEMENT_FICHIER r
                         ON COALESCE(r.ACTIF, TRUE)
                        AND UPPER(LTRIM(TRIM(r.NOM_STAGE), '@')) = :v_stage
                        AND REGEXP_LIKE(l.NOM_FICHIER, r.PATTERN_FICHIER)
                 WHERE NOT l.EXCLU
                 GROUP BY l.NOM_FICHIER, l.TAILLE, l.DT_DEPOT
            ),
            -- Dernier essai réel de chaque fichier (appel hors simulation, statut final)
            DERNIER AS (
                SELECT NOM_FICHIER, ID_EXECUTION, STATUT, DT_DEBUT, TAILLE_FICHIER_DEPOT, DT_DEPOT_FICHIER, CHEMIN_RANGEMENT
                  FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER
                 WHERE STAGE = :v_stage
                   AND STATUT IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT', 'ERREUR', 'NON_RECONNU', 'AMBIGU', 'ANNULE')
                   AND NOT COALESCE(MODE_SIMULATION, FALSE)
                QUALIFY ROW_NUMBER() OVER (PARTITION BY NOM_FICHIER ORDER BY DT_DEBUT DESC) = 1
            ),
            C AS (
                SELECT F.*, D.ID_EXECUTION, D.STATUT AS STATUT_DERNIER, D.CHEMIN_RANGEMENT,
                       -- même fichier que lors du dernier essai (pas redéposé)
                       CASE WHEN D.NOM_FICHIER IS NULL THEN FALSE
                            WHEN D.TAILLE_FICHIER_DEPOT IS NOT NULL AND D.DT_DEPOT_FICHIER IS NOT NULL
                                 THEN F.TAILLE = D.TAILLE_FICHIER_DEPOT AND F.DT_DEPOT = D.DT_DEPOT_FICHIER
                            -- essai antérieur à l'ajout des colonnes : dépôt avant le début de l'essai
                            ELSE COALESCE(F.DT_DEPOT <= D.DT_DEBUT, FALSE)
                       END AS MEME_FICHIER
                  FROM F
                  LEFT JOIN DERNIER D ON D.NOM_FICHIER = F.NOM_FICHIER
            )
            SELECT NOM_FICHIER, ID_EXECUTION AS ID_EXECUTION_DERNIER,
                   CASE WHEN NB_REGLES = 0 THEN 'SANS_REGLE'
                        WHEN :v_forcer THEN 'A_CHARGER'
                        WHEN MEME_FICHIER AND STATUT_DERNIER IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT')
                             THEN IFF(STARTSWITH(COALESCE(CHEMIN_RANGEMENT, ''), 'NON ARCHIVE'), 'NON_ARCHIVABLE', 'A_ARCHIVER')
                        WHEN MEME_FICHIER AND STATUT_DERNIER IN ('ERREUR', 'NON_RECONNU', 'AMBIGU') THEN 'EN_ERREUR_INCHANGE'
                        ELSE 'A_CHARGER'
                   END AS DECISION
              FROM C;

        SELECT OBJECT_CONSTRUCT(
                   'stage', :v_stage, 'dossier', :v_base, 'forcer', :v_forcer,
                   'a_traiter', COUNT_IF(DECISION IN ('A_CHARGER', 'A_ARCHIVER')) > 0,
                   'fichiers', ARRAY_AGG(IFF(DECISION = 'A_CHARGER', NOM_FICHIER, NULL)) WITHIN GROUP (ORDER BY NOM_FICHIER),
                   'a_archiver', ARRAY_AGG(IFF(DECISION = 'A_ARCHIVER',
                                               OBJECT_CONSTRUCT('fichier', NOM_FICHIER, 'id_execution', ID_EXECUTION_DERNIER),
                                               NULL)) WITHIN GROUP (ORDER BY NOM_FICHIER),
                   'nb_fichiers_stage', COUNT(*),
                   'nb_fichiers_a_charger', COUNT_IF(DECISION = 'A_CHARGER'),
                   'nb_fichiers_a_archiver', COUNT_IF(DECISION = 'A_ARCHIVER'),
                   'nb_fichiers_en_erreur_inchanges', COUNT_IF(DECISION = 'EN_ERREUR_INCHANGE'),
                   'fichiers_en_erreur_inchanges', ARRAY_SLICE(ARRAY_AGG(IFF(DECISION = 'EN_ERREUR_INCHANGE', NOM_FICHIER, NULL))
                                                               WITHIN GROUP (ORDER BY NOM_FICHIER), 0, 20),
                   'nb_fichiers_non_archivables', COUNT_IF(DECISION = 'NON_ARCHIVABLE'),
                   'nb_fichiers_sans_regle', COUNT_IF(DECISION = 'SANS_REGLE'),
                   'fichiers_sans_regle', ARRAY_SLICE(ARRAY_AGG(IFF(DECISION = 'SANS_REGLE', NOM_FICHIER, NULL))
                                                      WITHIN GROUP (ORDER BY NOM_FICHIER), 0, 20))
          INTO :v_resultat
          FROM ED_UPLOADS.TMP_CHGT_DET_FICHIERS;

        DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_LISTE_STAGE;
        DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_DET_FICHIERS;
    EXCEPTION
        WHEN OTHER THEN
            DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_LISTE_STAGE;
            DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_DET_FICHIERS;
            RAISE;
    END;

    RETURN TO_JSON(v_resultat);
END;
$$;

-- =====================================================================
-- 2. SP_LANCER_CHARGEMENT : charger les fichiers reçus et préparer leur archivage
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
-- Déroulé :
--   1. taille et date de dépôt de chaque fichier à charger (LIST), notées ensuite dans LOG_CHARGEMENT_FICHIER ;
--   2. SP_CHARGER_FICHIERS (inchangée) avec la liste, P_FORCER = TRUE (la détection, ou la demande explicite, a déjà
--      décidé ce qui doit être chargé, mode APPEND compris) ;
--   3. hors simulation, plan d'archivage ("archivage" du retour) : chaque fichier CHARGE ou CHARGE_AVEC_AVERTISSEMENT,
--      et chaque fichier de "a_archiver", avec les paramètres de son appel à SP_ARCHIVE_LOT :
--        source  '@BD.SCHEMA.STAGE/<dossier du fichier>/'
--        motif   '(.*/)?<nom exact échappé>'   (ne sélectionne que ce fichier, dans ce dossier)
--        cible   '@BD.SCHEMA.STAGE/<base>archives/AAAAMMJJ/<id_execution>/<sous-dossier du fichier>/'
--      "archivable" = FALSE si le chemin contient un caractère refusé par SP_ARCHIVE_LOT (autre que lettres sans accent,
--      chiffres, _ - . = /) : le fichier reste alors en place (noté NON ARCHIVE par SP_BILAN_TRAITEMENT).
--   Un fichier en erreur n'est jamais archivé. Cette procédure ne déplace aucun fichier.
--
-- Autres paramètres :
--   P_STAGE        le même que pour la détection ('BD.SCHEMA.STAGE' ou 'BD.SCHEMA.STAGE/dossier')
--   P_DRY_RUN      TRUE = simulation : contrôles complets, aucune table écrite, plan d'archivage vide
--   P_ERREUR_SI_KO TRUE = exception -20001 si un fichier est en erreur (tout est déjà journalisé).
--                  Le DAG passe FALSE : les fichiers chargés sont archivés d'abord, SP_BILAN_TRAITEMENT lève l'erreur ensuite.
--
-- Retour : VARIANT {statut, simulation, mode (DETECTION | MANUEL), id_execution, nb_fichiers_a_charger, nb_fichiers_charges,
--                   nb_fichiers_en_erreur, nb_fichiers_annules, nb_fichiers_a_archiver_seulement, nb_fichiers_a_ranger,
--                   nb_fichiers_non_archivables, fichiers_en_erreur: [{fichier, statut}],
--                   archivage: [{fichier, id_execution, source, motif, cible, archivable}], detection, chargement}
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
    e_ko          EXCEPTION (-20001, 'SP_LANCER_CHARGEMENT : au moins un fichier en erreur (laisse en place). Voir V_CHARGEMENT_EXECUTION, LOG_CHARGEMENT_FICHIER et LOG_CHARGEMENT_ERREUR (derniere execution).');
    e_param       EXCEPTION (-20003, 'P_STAGE doit valoir BD.SCHEMA.STAGE ou BD.SCHEMA.STAGE/dossier (sans @, dossier en lettres, chiffres, _ - /).');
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
    v_jour        VARCHAR;

    v_liste       ARRAY;
    v_res         VARIANT;
    v_run         VARCHAR;

    -- Bilan
    v_nb_a_charg  INTEGER DEFAULT 0;
    v_nb_a_arch   INTEGER DEFAULT 0;
    v_nb_charges  INTEGER DEFAULT 0;
    v_nb_erreur   INTEGER DEFAULT 0;
    v_nb_annules  INTEGER DEFAULT 0;
    v_nb_avert    INTEGER DEFAULT 0;
    v_nb_lignes   INTEGER DEFAULT 0;
    v_nb_ranger   INTEGER DEFAULT 0;
    v_nb_non_arch INTEGER DEFAULT 0;
    v_en_erreur   VARIANT;
    v_archivage   VARIANT;
    v_statut      VARCHAR;
    v_resultat    VARIANT;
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
        --    Taille et date de dépôt relevées juste avant (LIST du dossier traité ; un fichier pris ailleurs,
        --    par exemple dans archives/ en manuel, n'a pas ces valeurs)
        --    P_ERREUR_SI_KO = FALSE pour toujours recevoir son JSON (l'erreur est levée plus bas)
        --    P_FORCER = TRUE : la détection ou la demande manuelle a déjà décidé quoi charger (APPEND compris)
        -- -------------------------------------------------------------
        IF (v_nb_a_charg > 0) THEN
            CALL ED_UPLOADS.SP_CHGT_LISTER_STAGE(:v_stage, :v_base);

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

            -- Nom + taille + date de dépôt du fichier chargé : la détection saura s'il a été redéposé depuis
            UPDATE ED_UPLOADS.LOG_CHARGEMENT_FICHIER l
               SET TAILLE_FICHIER_DEPOT = s.TAILLE, DT_DEPOT_FICHIER = s.DT_DEPOT
              FROM ED_UPLOADS.TMP_CHGT_LISTE_STAGE s
             WHERE l.ID_EXECUTION = :v_run AND l.STAGE = :v_stage AND l.NOM_FICHIER = s.NOM_FICHIER;

            DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_LISTE_STAGE;
        END IF;

        -- -------------------------------------------------------------
        -- 3. Plan d'archivage (jamais en simulation) : un appel à SP_ARCHIVE_LOT par fichier, fait par le DAG
        --    Seuls les fichiers du dossier traité sont concernés (pas ceux déjà dans archives/ ou _conversion_chgt/)
        -- -------------------------------------------------------------
        v_jour := TO_CHAR(ED_UPLOADS.FN_CHGT_MAINTENANT(), 'YYYYMMDD');
        SELECT COALESCE(ARRAY_AGG(OBJECT_CONSTRUCT(
                   'fichier', NOM_FICHIER,
                   'id_execution', ID_RANG,
                   'source', '@' || :v_stage || '/' || DOSSIER,
                   'motif', '(.*/)?' || ED_UPLOADS.FN_CHGT_REGEX_EXACTE(NOM_SEUL),
                   'cible', '@' || :v_stage || '/' || :v_archives || :v_jour || '/' || ID_RANG || '/'
                            || SUBSTR(DOSSIER, LENGTH(:v_base) + 1),
                   -- caractères acceptés par SP_ARCHIVE_LOT (NOM_OK et CHEMIN_STRICT)
                   'archivable', REGEXP_LIKE(NOM_FICHIER, '[A-Za-z0-9_./=-]+')
                     AND REGEXP_LIKE(ID_RANG, '[A-Za-z0-9_-]+')))
                   WITHIN GROUP (ORDER BY NOM_FICHIER), ARRAY_CONSTRUCT()),
               COUNT(*),
               COUNT_IF(NOT (REGEXP_LIKE(NOM_FICHIER, '[A-Za-z0-9_./=-]+') AND REGEXP_LIKE(ID_RANG, '[A-Za-z0-9_-]+')))
          INTO :v_archivage, :v_nb_ranger, :v_nb_non_arch
          FROM (SELECT NOM_FICHIER,
                       COALESCE(IFF(DECISION = 'A_ARCHIVER', ID_EXECUTION_OK, ID_EXECUTION_FINAL), 'sans_id') AS ID_RANG,
                       REGEXP_SUBSTR(NOM_FICHIER, '[^/]+$') AS NOM_SEUL,
                       -- dossier du fichier avec / final ('' = racine du stage)
                       LEFT(NOM_FICHIER, LENGTH(NOM_FICHIER) - LENGTH(REGEXP_SUBSTR(NOM_FICHIER, '[^/]+$'))) AS DOSSIER
                  FROM ED_UPLOADS.TMP_CHGT_LANCER
                 WHERE NOT :v_dry
                   AND (DECISION = 'A_ARCHIVER'
                        OR (DECISION = 'A_CHARGER' AND STATUT_FINAL IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT')))
                   AND STARTSWITH(NOM_FICHIER, :v_base)
                   AND NOT STARTSWITH(NOM_FICHIER, :v_archives)
                   AND NOT REGEXP_LIKE(NOM_FICHIER, '(.*/)?_conversion_chgt/.*'));

        -- -------------------------------------------------------------
        -- 4. Bilan
        -- -------------------------------------------------------------
        SELECT COUNT_IF(STATUT_FINAL IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT')),
               COUNT_IF(STATUT_FINAL IN ('ERREUR', 'NON_RECONNU', 'AMBIGU')),
               COUNT_IF(STATUT_FINAL = 'ANNULE'),
               COALESCE(ARRAY_AGG(IFF(STATUT_FINAL IN ('ERREUR', 'NON_RECONNU', 'AMBIGU', 'ANNULE'),
                                      OBJECT_CONSTRUCT('fichier', NOM_FICHIER, 'statut', STATUT_FINAL), NULL))
                                  WITHIN GROUP (ORDER BY NOM_FICHIER), ARRAY_CONSTRUCT())
          INTO :v_nb_charges, :v_nb_erreur, :v_nb_annules, :v_en_erreur
          FROM ED_UPLOADS.TMP_CHGT_LANCER
         WHERE DECISION = 'A_CHARGER';
        v_nb_avert  := COALESCE(v_res:nb_avertissements::INTEGER, 0);
        v_nb_lignes := COALESCE(v_res:nb_lignes_chargees::INTEGER, 0);

        IF (v_nb_a_charg = 0 AND v_nb_a_arch = 0) THEN
            v_statut := 'AUCUN_FICHIER';
        ELSEIF (v_dry) THEN
            v_statut := COALESCE(v_res:statut::VARCHAR, 'SIMULATION_OK');
        ELSEIF (v_nb_erreur + v_nb_annules = 0) THEN
            v_statut := IFF(v_nb_avert > 0, 'SUCCES_AVEC_AVERTISSEMENTS', 'SUCCES');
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
            'nb_fichiers_a_ranger', v_nb_ranger,
            'nb_fichiers_non_archivables', v_nb_non_arch,
            'nb_avertissements', v_nb_avert,
            'nb_lignes_chargees', v_nb_lignes,
            'fichiers_en_erreur', v_en_erreur,
            'archivage', v_archivage,
            'detection', IFF(IS_OBJECT(v_json),
                             OBJECT_CONSTRUCT('nb_fichiers_stage', v_json:nb_fichiers_stage,
                                              'nb_fichiers_en_erreur_inchanges', v_json:nb_fichiers_en_erreur_inchanges,
                                              'fichiers_en_erreur_inchanges', v_json:fichiers_en_erreur_inchanges,
                                              'nb_fichiers_non_archivables', v_json:nb_fichiers_non_archivables,
                                              'nb_fichiers_sans_regle', v_json:nb_fichiers_sans_regle,
                                              'fichiers_sans_regle', v_json:fichiers_sans_regle), NULL),
            'chargement', v_res);

        DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_LANCER;
    EXCEPTION
        WHEN OTHER THEN
            -- Erreur inattendue : tables de session supprimées, erreur relancée (visible côté Airflow).
            -- Les fichiers restent en place.
            DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_LANCER;
            DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_LISTE_STAGE;
            RAISE;
    END;

    -- Échec visible côté Airflow, après chargement et journalisation
    IF (COALESCE(P_ERREUR_SI_KO, TRUE) AND NOT v_dry AND v_statut IN ('PARTIEL', 'ECHEC')) THEN
        RAISE e_ko;
    END IF;

    RETURN v_resultat;
END;
$$;

-- =====================================================================
-- 3. SP_BILAN_TRAITEMENT : résultat de l'archivage et échec si quelque chose reste à corriger
--
-- P_STAGE       le même que pour le chargement
-- P_CHARGEMENT  le retour de SP_LANCER_CHARGEMENT (texte JSON). Vide : la tâche de chargement a échoué (-20007).
-- P_ARCHIVAGES  tableau JSON, un élément par fichier archivable du plan, construit par le DAG :
--                 [{"fichier", "id_execution", "cible", "resultat": <retour de SP_ARCHIVE_LOT, ou null si l'appel a échoué>}]
-- P_ERREUR_SI_KO TRUE = exception -20001 s'il reste un fichier en erreur, -20004 si un archivage n'est pas SUCCESS
--
-- LOG_CHARGEMENT_FICHIER.CHEMIN_RANGEMENT, sur la ligne de l'essai qui a chargé le fichier :
--   SUCCESS                               -> chemin d'archive du fichier
--   PARTIAL, AUCUN_FICHIER, REFUSE, ERREUR, appel en échec
--                                         -> 'ECHEC ARCHIVAGE (<statut>) : <message>' ; le fichier reste en place,
--                                            la détection le propose de nouveau à l'archivage au run suivant
--   chemin non archivable                 -> 'NON ARCHIVE : ...' ; le fichier reste en place et n'est plus proposé
--                                            (à déplacer à la main, ou à renommer puis redéposer). Simple avertissement.
--
-- Retour : VARIANT {statut, statut_chargement, simulation, id_execution, nb_fichiers_en_erreur, nb_archives_ok,
--                   nb_archivages_ko, nb_non_archivables, fichiers_en_erreur, archivages_ko: [{fichier, statut, msg}]}
-- =====================================================================
CREATE OR REPLACE PROCEDURE SP_BILAN_TRAITEMENT(
    P_STAGE        VARCHAR,
    P_CHARGEMENT   VARCHAR,
    P_ARCHIVAGES   VARCHAR,
    P_ERREUR_SI_KO BOOLEAN DEFAULT TRUE
)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    e_ko          EXCEPTION (-20001, 'Au moins un fichier en erreur (laisse en place, repris s''il est redepose). Voir V_CHARGEMENT_EXECUTION, LOG_CHARGEMENT_FICHIER et LOG_CHARGEMENT_ERREUR (derniere execution).');
    e_archivage   EXCEPTION (-20004, 'Fichiers charges, mais au moins un archivage par SP_ARCHIVE_LOT en echec (fichier laisse en place, archivage repris au prochain run). Voir LOG_CHARGEMENT_FICHIER.CHEMIN_RANGEMENT et T_ARCHIVE_LOG.');
    e_sans_charg  EXCEPTION (-20007, 'SP_BILAN_TRAITEMENT : pas de resultat de chargement (la tache Chargement_fichiers a echoue, voir son log).');

    v_stage       VARCHAR;
    v_ch          VARIANT;
    v_plan        VARIANT;      -- plan d'archivage rendu par SP_LANCER_CHARGEMENT
    v_arch        VARIANT;
    v_dry         BOOLEAN;
    v_nb_erreur   INTEGER DEFAULT 0;
    v_nb_ok       INTEGER DEFAULT 0;
    v_nb_ko       INTEGER DEFAULT 0;
    v_nb_non_arch INTEGER DEFAULT 0;
    v_ko          VARIANT;
    v_statut      VARCHAR;
BEGIN
    v_stage := UPPER(SPLIT_PART(TRIM(LTRIM(TRIM(COALESCE(P_STAGE, '')), '@')), '/', 1));
    v_ch    := TRY_PARSE_JSON(NULLIF(TRIM(COALESCE(P_CHARGEMENT, '')), ''));
    v_arch  := TRY_PARSE_JSON(NULLIF(TRIM(COALESCE(P_ARCHIVAGES, '')), ''));
    IF (NOT IS_ARRAY(v_arch)) THEN
        v_arch := ARRAY_CONSTRUCT();
    END IF;

    IF (NOT IS_OBJECT(v_ch)) THEN
        RAISE e_sans_charg;
    END IF;
    -- Tâche de chargement en dry run Airflow : rien n'a été appelé, rien à noter
    IF (COALESCE(v_ch:dry_run::BOOLEAN, FALSE)) THEN
        RETURN OBJECT_CONSTRUCT('statut', 'DRY_RUN_AIRFLOW');
    END IF;
    v_dry       := COALESCE(v_ch:simulation::BOOLEAN, FALSE);
    v_plan      := IFF(IS_ARRAY(v_ch:archivage), v_ch:archivage, ARRAY_CONSTRUCT());
    v_nb_erreur := COALESCE(v_ch:nb_fichiers_en_erreur::INTEGER, 0) + COALESCE(v_ch:nb_fichiers_annules::INTEGER, 0);

    IF (NOT v_dry) THEN
        -- Fichiers dont le chemin n'est pas accepté par SP_ARCHIVE_LOT : laissés en place, plus proposés à l'archivage
        UPDATE ED_UPLOADS.LOG_CHARGEMENT_FICHIER l
           SET CHEMIN_RANGEMENT = 'NON ARCHIVE : nom ou chemin non supporte par SP_ARCHIVE_LOT (lettres sans accent, chiffres, _ - . = / seulement) ; fichier laisse sur le stage'
          FROM (SELECT f.VALUE:fichier::VARCHAR AS FICHIER, f.VALUE:id_execution::VARCHAR AS ID_EXECUTION
                  FROM TABLE(FLATTEN(INPUT => :v_plan)) f
                 WHERE NOT COALESCE(f.VALUE:archivable::BOOLEAN, FALSE)) a
         WHERE l.ID_EXECUTION = a.ID_EXECUTION AND l.STAGE = :v_stage AND l.NOM_FICHIER = a.FICHIER;

        -- Résultat de chaque appel à SP_ARCHIVE_LOT
        CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_BILAN AS
            SELECT f.VALUE:fichier::VARCHAR      AS FICHIER,
                   f.VALUE:id_execution::VARCHAR AS ID_EXECUTION,
                   f.VALUE:cible::VARCHAR        AS CIBLE,
                   -- retour de SP_ARCHIVE_LOT : objet, ou texte JSON
                   IFF(IS_VARCHAR(f.VALUE:resultat), TRY_PARSE_JSON(f.VALUE:resultat::VARCHAR), f.VALUE:resultat) AS RESULTAT
              FROM TABLE(FLATTEN(INPUT => :v_arch)) f;
        CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_BILAN_2 AS
            SELECT FICHIER, ID_EXECUTION,
                   COALESCE(RESULTAT:statut::VARCHAR, 'APPEL_EN_ECHEC') AS STATUT,
                   IFF(RESULTAT:statut::VARCHAR = 'SUCCESS',
                       RTRIM(CIBLE, '/') || '/' || REGEXP_SUBSTR(FICHIER, '[^/]+$'),
                       LEFT('ECHEC ARCHIVAGE (' || COALESCE(RESULTAT:statut::VARCHAR, 'APPEL_EN_ECHEC') || ') vers '
                            || COALESCE(CIBLE, '?') || ' : '
                            || COALESCE(RESULTAT:msg::VARCHAR,
                                        IFF(RESULTAT IS NULL, 'tache Airflow Archivage_fichier en echec, voir son log',
                                            IFF(RESULTAT:statut::VARCHAR = 'AUCUN_FICHIER', 'fichier absent du dossier source',
                                                'voir T_ARCHIVE_LOG'))), 2000)) AS CHEMIN
              FROM ED_UPLOADS.TMP_CHGT_BILAN;

        UPDATE ED_UPLOADS.LOG_CHARGEMENT_FICHIER l
           SET CHEMIN_RANGEMENT = b.CHEMIN
          FROM ED_UPLOADS.TMP_CHGT_BILAN_2 b
         WHERE l.ID_EXECUTION = b.ID_EXECUTION AND l.STAGE = :v_stage AND l.NOM_FICHIER = b.FICHIER;

        SELECT COUNT_IF(STATUT = 'SUCCESS'), COUNT_IF(STATUT <> 'SUCCESS'),
               COALESCE(ARRAY_AGG(IFF(STATUT <> 'SUCCESS',
                                      OBJECT_CONSTRUCT('fichier', FICHIER, 'statut', STATUT, 'msg', CHEMIN), NULL))
                                  WITHIN GROUP (ORDER BY FICHIER), ARRAY_CONSTRUCT())
          INTO :v_nb_ok, :v_nb_ko, :v_ko
          FROM ED_UPLOADS.TMP_CHGT_BILAN_2;
        DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_BILAN;
        DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_BILAN_2;

        v_nb_non_arch := COALESCE(v_ch:nb_fichiers_non_archivables::INTEGER, 0);
    END IF;

    v_statut := CASE WHEN v_dry THEN 'SIMULATION'
                     WHEN v_nb_erreur > 0 THEN 'ERREUR_CHARGEMENT'
                     WHEN v_nb_ko > 0 THEN 'ERREUR_ARCHIVAGE'
                     WHEN v_nb_non_arch > 0 THEN 'SUCCES_AVEC_AVERTISSEMENTS'
                     ELSE 'SUCCES' END;

    IF (COALESCE(P_ERREUR_SI_KO, TRUE) AND NOT v_dry) THEN
        IF (v_nb_erreur > 0) THEN
            RAISE e_ko;
        ELSEIF (v_nb_ko > 0) THEN
            RAISE e_archivage;
        END IF;
    END IF;

    RETURN OBJECT_CONSTRUCT(
        'statut', v_statut,
        'statut_chargement', v_ch:statut,
        'simulation', v_dry,
        'id_execution', v_ch:id_execution,
        'nb_fichiers_en_erreur', v_nb_erreur,
        'fichiers_en_erreur', v_ch:fichiers_en_erreur,
        'nb_archives_ok', v_nb_ok,
        'nb_archivages_ko', v_nb_ko,
        'nb_non_archivables', v_nb_non_arch,
        'archivages_ko', v_ko);
END;
$$;
