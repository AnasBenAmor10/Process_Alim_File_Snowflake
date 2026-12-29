USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA ED_UPLOADS;

ALTER TABLE ED_UPLOADS.LOG_CHARGEMENT_FICHIER ADD COLUMN IF NOT EXISTS TAILLE_FICHIER_DEPOT NUMBER(38,0);
ALTER TABLE ED_UPLOADS.LOG_CHARGEMENT_FICHIER ADD COLUMN IF NOT EXISTS DT_DEPOT_FICHIER TIMESTAMP_NTZ;

CREATE OR REPLACE FUNCTION FN_CHGT_REGEX_EXACTE(P_TEXTE VARCHAR)
RETURNS VARCHAR
AS
$$
    REPLACE(
        REGEXP_REPLACE(TRANSLATE(P_TEXTE, ']^' || CHR(92), CHR(1) || CHR(1) || CHR(1)),
                       '([.$*+?(){}|[])', '[\\1]'),
        CHR(1), '.')
$$;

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
                       CONVERT_TIMEZONE('UTC', 'Europe/Paris',
                           TRY_TO_TIMESTAMP_NTZ(REPLACE("last_modified", ' GMT', ''), 'DY, DD MON YYYY HH24:MI:SS')) AS DT_DEPOT
                  FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))) x;

    RETURN 'OK';
END;
$$;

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

    v_forcer      BOOLEAN;
    v_saisie      VARCHAR;
    v_stage       VARCHAR;
    v_base        VARCHAR;
    v_resultat    VARIANT;
BEGIN
    v_forcer := COALESCE(P_FORCER, FALSE);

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

        CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_DET_FICHIERS AS
            WITH F AS (
                SELECT l.NOM_FICHIER, l.TAILLE, l.DT_DEPOT, COUNT(r.ID_REGLE) AS NB_REGLES
                  FROM ED_UPLOADS.TMP_CHGT_LISTE_STAGE l
                  LEFT JOIN ED_UPLOADS.META_CHARGEMENT_FICHIER r
                         ON COALESCE(r.ACTIF, TRUE)
                        AND UPPER(LTRIM(TRIM(r.NOM_STAGE), '@')) = :v_stage
                        AND (REGEXP_LIKE(l.NOM_FICHIER, r.PATTERN_FICHIER)
                             OR REGEXP_LIKE(ED_UPLOADS.FN_CHGT_NOM_SANS_COPIE(l.NOM_FICHIER), r.PATTERN_FICHIER))
                 WHERE NOT l.EXCLU
                 GROUP BY l.NOM_FICHIER, l.TAILLE, l.DT_DEPOT
            ),
            DERNIER AS (
                SELECT NOM_FICHIER, STATUT, DT_DEBUT, TAILLE_FICHIER_DEPOT, DT_DEPOT_FICHIER
                  FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER
                 WHERE STAGE = :v_stage
                   AND STATUT IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT', 'ERREUR', 'NON_RECONNU', 'AMBIGU', 'ANNULE')
                   AND NOT COALESCE(MODE_SIMULATION, FALSE)
                QUALIFY ROW_NUMBER() OVER (PARTITION BY NOM_FICHIER ORDER BY DT_DEBUT DESC) = 1
            ),
            C AS (
                SELECT F.*, D.STATUT AS STATUT_DERNIER,
                       CASE WHEN D.NOM_FICHIER IS NULL THEN FALSE
                            WHEN D.TAILLE_FICHIER_DEPOT IS NOT NULL AND D.DT_DEPOT_FICHIER IS NOT NULL
                                 THEN F.TAILLE = D.TAILLE_FICHIER_DEPOT AND F.DT_DEPOT = D.DT_DEPOT_FICHIER
                            ELSE COALESCE(F.DT_DEPOT <= D.DT_DEBUT, FALSE)
                       END AS MEME_FICHIER
                  FROM F
                  LEFT JOIN DERNIER D ON D.NOM_FICHIER = F.NOM_FICHIER
            )
            SELECT NOM_FICHIER,
                   CASE WHEN NB_REGLES = 0 THEN 'SANS_REGLE'
                        WHEN :v_forcer THEN 'A_CHARGER'
                        WHEN MEME_FICHIER AND STATUT_DERNIER IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT')
                             THEN IFF(NOT CONTAINS(SUBSTR(NOM_FICHIER, LENGTH(:v_base) + 1), '/')
                                      AND REGEXP_LIKE(NOM_FICHIER, '[A-Za-z0-9_./=-]+'), 'A_ARCHIVER', 'DEJA_CHARGE')
                        WHEN MEME_FICHIER AND STATUT_DERNIER IN ('ERREUR', 'NON_RECONNU', 'AMBIGU') THEN 'EN_ERREUR_INCHANGE'
                        ELSE 'A_CHARGER'
                   END AS DECISION
              FROM C;

        SELECT OBJECT_CONSTRUCT(
                   'stage', :v_stage,
                   'fichiers', ARRAY_AGG(IFF(DECISION = 'A_CHARGER', NOM_FICHIER, NULL)) WITHIN GROUP (ORDER BY NOM_FICHIER),
                   'nb_fichiers_stage', COUNT(*),
                   'nb_fichiers_a_charger', COUNT_IF(DECISION = 'A_CHARGER'),
                   'nb_fichiers_a_archiver', COUNT_IF(DECISION = 'A_ARCHIVER'),
                   'nb_fichiers_en_erreur_inchanges', COUNT_IF(DECISION = 'EN_ERREUR_INCHANGE'),
                   'fichiers_en_erreur_inchanges', ARRAY_SLICE(ARRAY_AGG(IFF(DECISION = 'EN_ERREUR_INCHANGE', NOM_FICHIER, NULL))
                                                               WITHIN GROUP (ORDER BY NOM_FICHIER), 0, 20),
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
    e_ko          EXCEPTION (-20001, 'SP_LANCER_CHARGEMENT : au moins un fichier en erreur (laisse en place, repris s''il est redepose). Voir V_CHARGEMENT_EXECUTION, LOG_CHARGEMENT_FICHIER et LOG_CHARGEMENT_ERREUR (derniere execution).');
    e_param       EXCEPTION (-20003, 'P_STAGE doit valoir BD.SCHEMA.STAGE ou BD.SCHEMA.STAGE/dossier (sans @, dossier en lettres, chiffres, _ - /).');
    e_fichier     EXCEPTION (-20006, 'SP_LANCER_CHARGEMENT : un fichier demande est sur un autre stage que P_STAGE (donner des chemins relatifs au stage, ou @P_STAGE/chemin).');

    v_dry         BOOLEAN;
    v_saisie      VARCHAR;
    v_stage       VARCHAR;
    v_base        VARCHAR;
    v_texte       VARCHAR;
    v_json        VARIANT;
    v_det_charger VARIANT;
    v_tableau     VARIANT;
    v_noms        VARCHAR;
    v_mode        VARCHAR;
    v_nb_autres   INTEGER;

    v_liste       ARRAY;
    v_res         VARIANT;
    v_run         VARCHAR;

    v_nb_a_charg  INTEGER DEFAULT 0;
    v_nb_charges  INTEGER DEFAULT 0;
    v_nb_erreur   INTEGER DEFAULT 0;
    v_nb_annules  INTEGER DEFAULT 0;
    v_nb_avert    INTEGER DEFAULT 0;
    v_nb_lignes   INTEGER DEFAULT 0;
    v_en_erreur   VARIANT;
    v_statut      VARCHAR;

    v_nb_archiver INTEGER DEFAULT 0;
    v_motifs      VARCHAR;
    v_a_archiver  VARIANT;
    v_archivage   VARIANT;
    v_resultat    VARIANT;
BEGIN
    v_dry := COALESCE(P_DRY_RUN, FALSE);

    v_saisie := TRIM(LTRIM(TRIM(COALESCE(P_STAGE, '')), '@'));
    v_stage  := UPPER(SPLIT_PART(v_saisie, '/', 1));
    v_base   := TRIM(SUBSTR(v_saisie, LENGTH(SPLIT_PART(v_saisie, '/', 1)) + 2), '/');
    IF (NOT REGEXP_LIKE(v_stage, '[A-Z0-9_$]+[.][A-Z0-9_$]+[.][A-Z0-9_$]+')
        OR NOT REGEXP_LIKE(v_base, '[A-Za-z0-9_/-]*') OR CONTAINS(v_base, '//')) THEN
        RAISE e_param;
    END IF;
    v_base := IFF(v_base = '', '', v_base || '/');

    v_texte := TRIM(COALESCE(P_FICHIERS, ''));
    v_json  := TRY_PARSE_JSON(v_texte);
    IF (IS_OBJECT(v_json)) THEN
        v_mode        := 'DETECTION';
        v_det_charger := v_json:fichiers;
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
                SELECT f.VALUE::VARCHAR AS SAISIE FROM TABLE(FLATTEN(INPUT => :v_det_charger)) f
                UNION ALL
                SELECT f.VALUE::VARCHAR FROM TABLE(FLATTEN(INPUT => :v_tableau)) f
                UNION ALL
                SELECT s.VALUE::VARCHAR FROM TABLE(SPLIT_TO_TABLE(COALESCE(:v_noms, ''), ',')) s
            ),
            N AS (
                SELECT IFF(STARTSWITH(TRIM(SAISIE), '@'), UPPER(SPLIT_PART(LTRIM(TRIM(SAISIE), '@'), '/', 1)), :v_stage) AS STAGE_SAISI,
                       LTRIM(IFF(STARTSWITH(TRIM(SAISIE), '@'),
                                 SUBSTR(LTRIM(TRIM(SAISIE), '@'), LENGTH(SPLIT_PART(LTRIM(TRIM(SAISIE), '@'), '/', 1)) + 2),
                                 TRIM(SAISIE)), '/') AS NOM_FICHIER
                  FROM BRUT
                 WHERE NULLIF(TRIM(SAISIE), '') IS NOT NULL
            )
            SELECT DISTINCT NOM_FICHIER, STAGE_SAISI, CAST(NULL AS VARCHAR(30)) AS STATUT_FINAL
              FROM N
             WHERE NOM_FICHIER <> '';

        SELECT COUNT_IF(STAGE_SAISI <> :v_stage), COUNT(*)
          INTO :v_nb_autres, :v_nb_a_charg
          FROM ED_UPLOADS.TMP_CHGT_LANCER;
        IF (v_nb_autres > 0) THEN
            RAISE e_fichier;
        END IF;

        CALL ED_UPLOADS.SP_CHGT_LISTER_STAGE(:v_stage, :v_base);

        IF (v_nb_a_charg > 0) THEN
            SELECT ARRAY_AGG('@' || :v_stage || '/' || NOM_FICHIER) WITHIN GROUP (ORDER BY NOM_FICHIER)
              INTO :v_liste
              FROM ED_UPLOADS.TMP_CHGT_LANCER;
            CALL ED_UPLOADS.SP_CHARGER_FICHIERS(:v_liste, NULL, :v_dry, FALSE, TRUE);
            SELECT $1 INTO :v_res FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
            v_run := v_res:id_execution::VARCHAR;

            UPDATE ED_UPLOADS.TMP_CHGT_LANCER t
               SET STATUT_FINAL = l.STATUT
              FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER l
             WHERE l.ID_EXECUTION = :v_run AND l.STAGE = :v_stage AND l.NOM_FICHIER = t.NOM_FICHIER;

            UPDATE ED_UPLOADS.LOG_CHARGEMENT_FICHIER l
               SET TAILLE_FICHIER_DEPOT = s.TAILLE, DT_DEPOT_FICHIER = s.DT_DEPOT
              FROM ED_UPLOADS.TMP_CHGT_LISTE_STAGE s
             WHERE l.ID_EXECUTION = :v_run AND l.STAGE = :v_stage AND l.NOM_FICHIER = s.NOM_FICHIER;
        END IF;

        IF (NOT v_dry) THEN
            SELECT COUNT(*),
                   LISTAGG(ED_UPLOADS.FN_CHGT_REGEX_EXACTE(SUBSTR(s.NOM_FICHIER, LENGTH(:v_base) + 1)), '|')
                       WITHIN GROUP (ORDER BY s.NOM_FICHIER),
                   ARRAY_AGG(s.NOM_FICHIER) WITHIN GROUP (ORDER BY s.NOM_FICHIER)
              INTO :v_nb_archiver, :v_motifs, :v_a_archiver
              FROM ED_UPLOADS.TMP_CHGT_LISTE_STAGE s
              JOIN (SELECT NOM_FICHIER, STATUT, DT_DEBUT, TAILLE_FICHIER_DEPOT, DT_DEPOT_FICHIER
                      FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER
                     WHERE STAGE = :v_stage
                       AND STATUT IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT', 'ERREUR', 'NON_RECONNU', 'AMBIGU', 'ANNULE')
                       AND NOT COALESCE(MODE_SIMULATION, FALSE)
                    QUALIFY ROW_NUMBER() OVER (PARTITION BY NOM_FICHIER ORDER BY DT_DEBUT DESC) = 1) d
                ON d.NOM_FICHIER = s.NOM_FICHIER
             WHERE NOT s.EXCLU
               AND d.STATUT IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT')
               AND NOT CONTAINS(SUBSTR(s.NOM_FICHIER, LENGTH(:v_base) + 1), '/')
               AND REGEXP_LIKE(s.NOM_FICHIER, '[A-Za-z0-9_./=-]+')
               AND CASE WHEN d.TAILLE_FICHIER_DEPOT IS NOT NULL AND d.DT_DEPOT_FICHIER IS NOT NULL
                             THEN s.TAILLE = d.TAILLE_FICHIER_DEPOT AND s.DT_DEPOT = d.DT_DEPOT_FICHIER
                        ELSE COALESCE(s.DT_DEPOT <= d.DT_DEBUT, FALSE)
                   END;

            IF (v_nb_archiver > 0 AND v_nb_archiver <= 1000 AND COALESCE(v_motifs, '') <> '') THEN
                v_archivage := OBJECT_CONSTRUCT(
                    'source', '@' || v_stage || '/' || v_base,
                    'motif', '(.*/)?(' || v_motifs || ')',
                    'cible', '@' || v_stage || '/' || v_base || 'archives/'
                             || TO_CHAR(ED_UPLOADS.FN_CHGT_MAINTENANT(), 'YYYYMMDD') || '/'
                             || COALESCE(v_run, 'reprise_' || TO_CHAR(ED_UPLOADS.FN_CHGT_MAINTENANT(), 'HH24MISS')) || '/',
                    'nb_fichiers', v_nb_archiver,
                    'fichiers', v_a_archiver);
            END IF;
        END IF;

        SELECT COUNT_IF(STATUT_FINAL IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT')),
               COUNT_IF(STATUT_FINAL IN ('ERREUR', 'NON_RECONNU', 'AMBIGU')),
               COUNT_IF(STATUT_FINAL = 'ANNULE'),
               COALESCE(ARRAY_AGG(IFF(STATUT_FINAL IN ('ERREUR', 'NON_RECONNU', 'AMBIGU', 'ANNULE'),
                                      OBJECT_CONSTRUCT('fichier', NOM_FICHIER, 'statut', STATUT_FINAL), NULL))
                                  WITHIN GROUP (ORDER BY NOM_FICHIER), ARRAY_CONSTRUCT())
          INTO :v_nb_charges, :v_nb_erreur, :v_nb_annules, :v_en_erreur
          FROM ED_UPLOADS.TMP_CHGT_LANCER;
        v_nb_avert  := COALESCE(v_res:nb_avertissements::INTEGER, 0);
        v_nb_lignes := COALESCE(v_res:nb_lignes_chargees::INTEGER, 0);

        IF (v_nb_a_charg = 0) THEN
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
            'id_execution', v_run,
            'nb_fichiers_a_charger', v_nb_a_charg,
            'nb_fichiers_charges', v_nb_charges,
            'nb_fichiers_en_erreur', v_nb_erreur,
            'nb_fichiers_annules', v_nb_annules,
            'nb_avertissements', v_nb_avert,
            'nb_lignes_chargees', v_nb_lignes,
            'fichiers_en_erreur', v_en_erreur,
            'archivage', v_archivage,
            'chargement', v_res);

        DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_LANCER;
        DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_LISTE_STAGE;
    EXCEPTION
        WHEN OTHER THEN
            DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_LANCER;
            DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_LISTE_STAGE;
            RAISE;
    END;

    IF (COALESCE(P_ERREUR_SI_KO, TRUE) AND NOT v_dry AND v_statut IN ('PARTIEL', 'ECHEC')) THEN
        RAISE e_ko;
    END IF;

    RETURN v_resultat;
END;
$$;
