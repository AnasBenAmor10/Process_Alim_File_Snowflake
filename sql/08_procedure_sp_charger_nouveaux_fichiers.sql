-- =====================================================================
-- 08 - SP_CHARGER_NOUVEAUX_FICHIERS : point d'entrée du DAG Airflow (un seul CALL, aucun SQL dans le DAG)
--
-- Les fichiers arrivent directement à la racine du stage (ou d'un dossier de base, voir P_STAGE).
-- À chaque passage, la procédure :
--
--   1. liste le stage (LIST), sans les sous-dossiers archives/ et _conversion_chgt/ ;
--   2. garde les fichiers qui correspondent à au moins une règle active de META_CHARGEMENT_FICHIER
--      (même correspondance que SP_CHARGER_FICHIERS) ; les autres fichiers ne sont pas touchés ;
--   3. décide pour chaque fichier, d'après LOG_CHARGEMENT_FICHIER (appels réels, hors simulation) :
--        - jamais chargé avec succès                       -> à charger
--        - dernier état en erreur (ERREUR, NON_RECONNU, AMBIGU, ANNULE) -> à charger de nouveau
--        - déjà chargé, mais redéposé depuis (date de dépôt du fichier après le début de ce chargement)
--                                                           -> à charger (nouvelle version du fichier)
--        - déjà chargé et pas redéposé : le déplacement vers archives/ a échoué la dernière fois
--                                                           -> pas rechargé, seulement archivé ;
--   4. appelle SP_CHARGER_FICHIERS avec la liste (inchangée, P_FORCER = TRUE : un fichier encore
--      présent à la racine est une nouvelle version, même en mode APPEND) ;
--   5. déplace chaque fichier chargé avec succès vers archives/AAAAMMJJ/<id_execution>/ (COPY FILES puis
--      REMOVE), après le chargement seulement. Un fichier en erreur reste à la racine : il est repris au
--      passage suivant. Le chemin d'archive (ou l'échec du déplacement) est noté dans
--      LOG_CHARGEMENT_FICHIER.CHEMIN_RANGEMENT.
--
-- Paramètres :
--   P_STAGE        'BD.SCHEMA.STAGE' (sans @), ou 'BD.SCHEMA.STAGE/dossier' pour ne traiter qu'un dossier
--                  du stage (ses archives vont alors dans dossier/archives/). Les PATTERN_FICHIER des règles
--                  restent relatifs à la racine du stage.
--   P_DRY_RUN      TRUE = simulation : liste et contrôles complets, aucune écriture en table finale,
--                  aucun fichier déplacé
--   P_ERREUR_SI_KO TRUE = exception -20001 si un fichier est encore en erreur, -20004 si un déplacement
--                  a échoué (la tâche Airflow passe en échec, tout est déjà journalisé)
--   P_FORCER       TRUE = charge tous les fichiers présents qui ont une règle, sans regarder les logs :
--                  un fichier déjà chargé (dont seul l'archivage restait à faire) est rechargé
--
-- Retour : VARIANT {statut, id_execution, nb_fichiers_stage, nb_fichiers_a_charger, nb_fichiers_charges,
--                   nb_fichiers_en_erreur, nb_fichiers_archives, nb_deplacements_ko, ..., chargement: <JSON
--                   de SP_CHARGER_FICHIERS>}
--   statut AUCUN_FICHIER : rien à faire (aucune erreur).
--
-- Prérequis : sql/01 à sql/04 déployés (sql/01 ajoute la colonne CHEMIN_RANGEMENT). Le rôle doit pouvoir
-- lister, lire, écrire et supprimer sur le stage (LIST, COPY FILES, REMOVE).
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA ED_UPLOADS;

-- Colonne du chemin d'archive (aussi dans sql/01, pour une installation neuve)
ALTER TABLE ED_UPLOADS.LOG_CHARGEMENT_FICHIER ADD COLUMN IF NOT EXISTS CHEMIN_RANGEMENT VARCHAR(2000);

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

CREATE OR REPLACE PROCEDURE SP_CHARGER_NOUVEAUX_FICHIERS(
    P_STAGE        VARCHAR,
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
    e_ko          EXCEPTION (-20001, 'SP_CHARGER_NOUVEAUX_FICHIERS : au moins un fichier en erreur (laisse a la racine du stage, repris au prochain passage). Voir V_CHARGEMENT_EXECUTION, LOG_CHARGEMENT_FICHIER et LOG_CHARGEMENT_ERREUR (derniere execution).');
    e_param       EXCEPTION (-20003, 'SP_CHARGER_NOUVEAUX_FICHIERS : P_STAGE doit valoir BD.SCHEMA.STAGE ou BD.SCHEMA.STAGE/dossier (sans @, dossier en lettres, chiffres, _ - /).');
    e_deplacement EXCEPTION (-20004, 'SP_CHARGER_NOUVEAUX_FICHIERS : fichiers charges, mais au moins un deplacement vers archives/ en echec. Voir LOG_CHARGEMENT_FICHIER.CHEMIN_RANGEMENT (derniere execution).');
    e_stage       EXCEPTION (-20005, 'SP_CHARGER_NOUVEAUX_FICHIERS : stage introuvable ou non visible par le role (SHOW STAGES).');

    v_dry         BOOLEAN;
    v_forcer      BOOLEAN;
    v_saisie      VARCHAR;
    v_stage       VARCHAR;      -- BD.SCHEMA.STAGE en majuscules (comme dans les logs)
    v_base        VARCHAR;      -- dossier de base avec / final, '' = racine du stage
    v_archives    VARCHAR;      -- v_base || 'archives/'
    v_nb_stages   INTEGER;
    v_type_stage  VARCHAR;
    v_url         VARCHAR;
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
    v_conflit     BOOLEAN;
    v_nb_suppr    INTEGER;
    v_chemin      VARCHAR;

    -- Bilan
    v_nb_stage    INTEGER DEFAULT 0;
    v_nb_sans     INTEGER DEFAULT 0;
    v_sans_regle  ARRAY;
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
    v_dry    := COALESCE(P_DRY_RUN, FALSE);
    v_forcer := COALESCE(P_FORCER, FALSE);

    -- -----------------------------------------------------------------
    -- 0. Paramètre P_STAGE : BD.SCHEMA.STAGE[/dossier]
    -- -----------------------------------------------------------------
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
        -- -------------------------------------------------------------
        -- 1. Type du stage (interne / externe) : sert à retrouver le chemin relatif dans la sortie de LIST
        -- -------------------------------------------------------------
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
        -- Stage externe : LIST rend l'URL complète (s3://bucket/chemin/...) ; stage interne : nom_du_stage/chemin
        v_url := IFF(STARTSWITH(UPPER(v_type_stage), 'EXTERNAL'), RTRIM(TRIM(v_url), '/') || '/', NULL);

        -- -------------------------------------------------------------
        -- 2. Contenu du stage (ou du dossier de base)
        -- -------------------------------------------------------------
        v_sql := 'LIST @' || v_stage || IFF(v_base = '', '', '/' || v_base);
        EXECUTE IMMEDIATE :v_sql;
        CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_NF_LISTE AS
            SELECT x.*,
                   -- Exclus : archives, CSV temporaires des XLSX, marqueurs de dossier, chemin non interprété
                   (NOM_FICHIER IS NULL
                    OR NOT STARTSWITH(NOM_FICHIER, :v_base)
                    OR STARTSWITH(NOM_FICHIER, :v_archives)
                    OR REGEXP_LIKE(NOM_FICHIER, '(.*/)?_conversion_chgt/.*')
                    OR ENDSWITH(NOM_FICHIER, '/')) AS EXCLU
              FROM (SELECT "name" AS NOM_LISTE,
                           "size" AS TAILLE,
                           IFF(:v_url IS NULL,
                               SUBSTR("name", POSITION('/' IN "name") + 1),
                               IFF(STARTSWITH(LOWER("name"), LOWER(:v_url)), SUBSTR("name", LENGTH(:v_url) + 1), NULL))
                                AS NOM_FICHIER,
                           -- LIST : 'Wed, 25 Dec 2026 10:00:00 GMT' -> heure de Paris, comme les dates des logs
                           CONVERT_TIMEZONE('UTC', 'Europe/Paris',
                               TRY_TO_TIMESTAMP_NTZ(REPLACE("last_modified", ' GMT', ''), 'DY, DD MON YYYY HH24:MI:SS')) AS DT_DEPOT
                      FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))) x;

        SELECT COUNT_IF(NOT EXCLU) INTO :v_nb_stage FROM ED_UPLOADS.TMP_CHGT_NF_LISTE;

        -- -------------------------------------------------------------
        -- 3. Règle de chaque fichier et décision d'après les logs
        -- -------------------------------------------------------------
        CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_NF_FICHIERS AS
            WITH F AS (
                SELECT l.NOM_FICHIER, l.DT_DEPOT,
                       COUNT(r.ID_REGLE) AS NB_REGLES
                  FROM ED_UPLOADS.TMP_CHGT_NF_LISTE l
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
            SELECT F.NOM_FICHIER, F.DT_DEPOT, F.NB_REGLES,
                   OK.ID_EXECUTION AS ID_EXECUTION_OK, OK.DT_DEBUT AS DT_DEBUT_OK,
                   CASE WHEN F.NB_REGLES = 0 THEN 'SANS_REGLE'
                        -- Chargé avec succès et pas redéposé depuis : seulement l'archivage à reprendre (sauf forçage)
                        WHEN NOT :v_forcer AND OK.DT_DEBUT IS NOT NULL AND F.DT_DEPOT IS NOT NULL AND F.DT_DEPOT <= OK.DT_DEBUT THEN 'A_ARCHIVER'
                        ELSE 'A_CHARGER'
                   END AS DECISION,
                   CAST(NULL AS VARCHAR(30))   AS STATUT_FINAL,
                   CAST(NULL AS VARCHAR(36))   AS ID_EXECUTION_FINAL
              FROM F
              LEFT JOIN OK ON OK.NOM_FICHIER = F.NOM_FICHIER;

        SELECT COUNT_IF(DECISION = 'SANS_REGLE'), COUNT_IF(DECISION = 'A_CHARGER'), COUNT_IF(DECISION = 'A_ARCHIVER'),
               ARRAY_SLICE(ARRAY_AGG(IFF(DECISION = 'SANS_REGLE', NOM_FICHIER, NULL)) WITHIN GROUP (ORDER BY NOM_FICHIER), 0, 20)
          INTO :v_nb_sans, :v_nb_a_charg, :v_nb_a_arch, :v_sans_regle
          FROM ED_UPLOADS.TMP_CHGT_NF_FICHIERS;

        -- -------------------------------------------------------------
        -- 4. Chargement : SP_CHARGER_FICHIERS, inchangée
        --    P_ERREUR_SI_KO = FALSE pour toujours recevoir son JSON ; l'erreur est levée plus bas, après l'archivage
        --    P_FORCER = TRUE : un fichier encore présent à la racine est une nouvelle version (mode APPEND compris)
        -- -------------------------------------------------------------
        IF (v_nb_a_charg > 0) THEN
            SELECT ARRAY_AGG('@' || :v_stage || '/' || NOM_FICHIER) WITHIN GROUP (ORDER BY NOM_FICHIER)
              INTO :v_liste
              FROM ED_UPLOADS.TMP_CHGT_NF_FICHIERS
             WHERE DECISION = 'A_CHARGER';
            CALL ED_UPLOADS.SP_CHARGER_FICHIERS(:v_liste, NULL, :v_dry, FALSE, TRUE);
            SELECT $1 INTO :v_res FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
            v_run := v_res:id_execution::VARCHAR;

            UPDATE ED_UPLOADS.TMP_CHGT_NF_FICHIERS t
               SET STATUT_FINAL = l.STATUT, ID_EXECUTION_FINAL = l.ID_EXECUTION
              FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER l
             WHERE l.ID_EXECUTION = :v_run AND l.STAGE = :v_stage AND l.NOM_FICHIER = t.NOM_FICHIER
               AND t.DECISION = 'A_CHARGER';
        END IF;

        -- -------------------------------------------------------------
        -- 5. Archivage des fichiers chargés (jamais en simulation) : COPY FILES puis REMOVE
        -- -------------------------------------------------------------
        IF (NOT v_dry) THEN
            v_jour := TO_CHAR(ED_UPLOADS.FN_CHGT_MAINTENANT(), 'YYYYMMDD');
            rs_deplacer := (SELECT NOM_FICHIER,
                                   IFF(DECISION = 'A_ARCHIVER', ID_EXECUTION_OK, ID_EXECUTION_FINAL) AS ID_EXECUTION_RANGEMENT
                              FROM ED_UPLOADS.TMP_CHGT_NF_FICHIERS
                             WHERE DECISION = 'A_ARCHIVER'
                                OR (DECISION = 'A_CHARGER' AND STATUT_FINAL IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT'))
                             ORDER BY NOM_FICHIER);
            FOR d IN rs_deplacer DO
                v_fichier := d.NOM_FICHIER;
                v_id_rang := d.ID_EXECUTION_RANGEMENT;
                v_relatif := SUBSTR(v_fichier, LENGTH(v_base) + 1);
                v_dossier := v_archives || v_jour || '/' || v_id_rang || '/';
                v_chemin  := NULL;
                BEGIN
                    v_sql := 'COPY FILES INTO @' || v_stage || '/' || v_dossier
                          || ' FROM @' || v_stage || IFF(v_base = '', '', '/' || RTRIM(v_base, '/'))
                          || ' FILES = (' || ED_UPLOADS.FN_CHGT_LITTERAL(v_relatif) || ')';
                    EXECUTE IMMEDIATE :v_sql;

                    -- REMOVE @stage/chemin supprime tout ce qui commence par ce chemin : si un autre objet du stage
                    -- commence pareil (ex. clients.csv et clients.csv.old), suppression par expression exacte
                    SELECT COUNT(*) > 0 INTO :v_conflit
                      FROM ED_UPLOADS.TMP_CHGT_NF_LISTE
                     WHERE NOM_FICHIER <> :v_fichier AND STARTSWITH(NOM_FICHIER, :v_fichier);
                    IF (v_conflit) THEN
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
                                 || v_nb_suppr || ' fichier(s) supprime(s) au lieu de 1 a la racine';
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
        -- 6. Bilan (état final de chaque fichier)
        -- -------------------------------------------------------------
        SELECT COUNT_IF(STATUT_FINAL IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT')),
               COUNT_IF(STATUT_FINAL IN ('ERREUR', 'NON_RECONNU', 'AMBIGU')),
               COUNT_IF(STATUT_FINAL = 'ANNULE')
          INTO :v_nb_charges, :v_nb_erreur, :v_nb_annules
          FROM ED_UPLOADS.TMP_CHGT_NF_FICHIERS
         WHERE DECISION = 'A_CHARGER';

        SELECT COALESCE(SUM(l.NB_AVERTISSEMENTS), 0), COALESCE(SUM(l.NB_LIGNES_TABLE_FINALE), 0)
          INTO :v_nb_avert, :v_nb_lignes
          FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER l
          JOIN ED_UPLOADS.TMP_CHGT_NF_FICHIERS t
            ON l.ID_EXECUTION = t.ID_EXECUTION_FINAL AND l.STAGE = :v_stage AND l.NOM_FICHIER = t.NOM_FICHIER;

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
            'statut', v_statut, 'simulation', v_dry, 'forcer', v_forcer,
            'stage', v_stage, 'dossier', v_base,
            'id_execution', v_res:id_execution::VARCHAR,
            'nb_fichiers_stage', v_nb_stage,
            'nb_fichiers_sans_regle', v_nb_sans, 'fichiers_sans_regle', v_sans_regle,
            'nb_fichiers_a_charger', v_nb_a_charg,
            'nb_fichiers_charges', v_nb_charges,
            'nb_fichiers_en_erreur', v_nb_erreur,
            'nb_fichiers_annules', v_nb_annules,
            'nb_fichiers_a_archiver_seulement', v_nb_a_arch,
            'nb_fichiers_archives', v_nb_archives,
            'nb_deplacements_ko', v_nb_depl_ko,
            'nb_avertissements', v_nb_avert,
            'nb_lignes_chargees', v_nb_lignes,
            'chargement', v_res);

        DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_NF_LISTE;
        DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_NF_FICHIERS;
    EXCEPTION
        WHEN OTHER THEN
            -- Erreur inattendue (stage, droits, LIST...) : tables de session supprimées, erreur relancée
            -- (visible côté Airflow). Les fichiers restent à la racine et seront repris.
            DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_NF_LISTE;
            DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_NF_FICHIERS;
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
