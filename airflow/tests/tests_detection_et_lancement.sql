-- =====================================================================
-- TESTS AIRFLOW - SP_DETECTER_NOUVEAUX_FICHIERS, SP_LANCER_CHARGEMENT, SP_ARCHIVE_LOT et SP_BILAN_TRAITEMENT :
--                 détection, fichier en erreur non redéposé, reprise après redépôt, annulés,
--                 archivage, nom non archivable, archivage en échec puis repris, forçage, lancement direct
--
-- Prérequis : sql/01 à sql/04 puis airflow/sql/ED_UPLOADS_AIRFLOW.sql déployés ; droit d'exécuter
-- SP_ARCHIVE_LOT et d'écrire dans T_ARCHIVE_LOG. Indépendant de tests/01 et tests/02.
-- Tout se passe dans le sous-dossier tests_detection/ d'un stage existant : les procédures sont appelées avec
-- P_STAGE = '<stage>/tests_detection', elles ne voient donc rien d'autre du stage.
-- Chaque passage fait comme le DAG (procédure TEST_DET_APPELER) :
--   sans nom de fichier : détection ; rien à charger ni à archiver -> RIEN_A_TRAITER (le DAG s'arrête là) ;
--   puis lancement avec le JSON de la détection (ou directement avec les noms donnés), P_ERREUR_SI_KO = FALSE ;
--   puis un appel à SP_ARCHIVE_LOT par fichier archivable du plan ; puis SP_BILAN_TRAITEMENT.
-- Objets de test : tables TEST_DET_*, procédures TEST_DET_* (supprimées en fin de script),
-- règles 'TEST DETECTION ...' (supprimées en fin de script).
-- Lancer le script en entier (Run All), puis lire les résultats de la section 5 : RESULTAT = OK partout.
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA ED_UPLOADS;

-- >>> À RENSEIGNER : ton stage existant (interne, nom complet, sans @)
SET STAGE_TEST = 'BD_LEGACY_SDD_C3.BSPOC.MON_STAGE_EXISTANT';
-- Procédure d'archivage (existante)
SET PROC_ARCHIVE = 'BD_ADM_OPS_TRV_HPRD.SH_PLATFORM_ARCHIVE_C1.SP_ARCHIVE_LOT';

SET STAGE_TEST_N = (SELECT UPPER(LTRIM(TRIM($STAGE_TEST), '@')));
SET DOSSIER_TEST = 'tests_detection/';
SET P_STAGE_TEST = (SELECT $STAGE_TEST_N || '/tests_detection');
SET ORDRE_REMOVE = (SELECT 'REMOVE @' || $STAGE_TEST_N || '/tests_detection/');
SET ORDRE_LIST   = (SELECT 'LIST @' || $STAGE_TEST_N || '/tests_detection/');

-- ---------------------------------------------------------------------
-- 1. Nettoyage et outils de test
-- ---------------------------------------------------------------------
EXECUTE IMMEDIATE $ORDRE_REMOVE;
DELETE FROM ED_UPLOADS.LOG_CHARGEMENT_ERREUR
 WHERE (STAGE = $STAGE_TEST_N AND STARTSWITH(NOM_FICHIER, $DOSSIER_TEST))
    OR TABLE_CIBLE LIKE CURRENT_DATABASE() || '.ED_UPLOADS.TEST_DET_%';
DELETE FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER WHERE STAGE = $STAGE_TEST_N AND STARTSWITH(NOM_FICHIER, $DOSSIER_TEST);
DELETE FROM ED_UPLOADS.META_CHARGEMENT_FICHIER WHERE COMMENTAIRE LIKE 'TEST DETECTION %';
DROP TABLE IF EXISTS ED_UPLOADS.TEST_DET_OW;
DROP TABLE IF EXISTS ED_UPLOADS.TEST_DET_AP;
CREATE OR REPLACE TABLE ED_UPLOADS.TEST_DET_RESULTATS (NUM_TEST VARCHAR, RESULTAT VARIANT, DT TIMESTAMP_NTZ);

-- Dépose un fichier texte sur le stage (écrase s'il existe)
CREATE OR REPLACE PROCEDURE ED_UPLOADS.TEST_DET_DEPOSER(P_STAGE VARCHAR, P_CHEMIN VARCHAR, P_CONTENU VARCHAR)
RETURNS VARCHAR
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'deposer'
EXECUTE AS CALLER
AS
$$
import io
def deposer(session, stage, chemin, contenu):
    session.file.put_stream(io.BytesIO(contenu.encode('utf-8')), '@' + stage + '/' + chemin,
                            auto_compress=False, overwrite=True)
    return chemin
$$;

-- Archivage en échec simulé (même signature et même forme de retour que SP_ARCHIVE_LOT ; ne touche à rien)
CREATE OR REPLACE PROCEDURE ED_UPLOADS.TEST_DET_ARCHIVE_KO(P_STAGE_SRC VARCHAR, P_PATTERN VARCHAR, P_DATE VARCHAR,
                                                          P_TARGET VARCHAR, P_MODE VARCHAR)
RETURNS VARIANT
LANGUAGE SQL
AS
$$
BEGIN
    RETURN OBJECT_CONSTRUCT('statut', 'PARTIAL', 'msg', 'TEST : 1 ecart(s) de verification : AUCUN fichier source supprime');
END;
$$;

-- Fait comme le DAG et rend l'exception éventuelle au lieu de la lever.
--   P_FICHIERS NULL : détection (P_FORCER) ; rien à traiter -> RIEN_A_TRAITER ; sinon lancement avec son JSON
--   P_FICHIERS rempli : lancement direct avec ces noms
--   puis P_PROC_ARCHIVE (SP_ARCHIVE_LOT, ou TEST_DET_ARCHIVE_KO) pour chaque fichier archivable, puis SP_BILAN_TRAITEMENT
--   (P_ERREUR_SI_KO est passé au bilan, comme dans le DAG)
CREATE OR REPLACE PROCEDURE ED_UPLOADS.TEST_DET_APPELER(P_STAGE VARCHAR, P_FICHIERS VARCHAR, P_DRY_RUN BOOLEAN,
                                                       P_ERREUR_SI_KO BOOLEAN, P_FORCER BOOLEAN,
                                                       P_PROC_ARCHIVE VARCHAR)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    v_liste     VARCHAR;
    v_det       VARIANT;
    v_ch        VARIANT;
    v_ch_txt    VARCHAR;
    v_plan      VARIANT;
    v_res       VARIANT;
    v_resultats ARRAY DEFAULT ARRAY_CONSTRUCT();
    v_res_txt   VARCHAR;
    v_bilan     VARIANT;
    v_sql       VARCHAR;
    v_src       VARCHAR;
    v_motif     VARCHAR;
    v_date      VARCHAR DEFAULT NULL;
    v_cible     VARCHAR;
    v_mode      VARCHAR DEFAULT 'DEPLACE';
    v_fichier   VARCHAR;
    v_id        VARCHAR;
    rs          RESULTSET;
BEGIN
    IF (P_FICHIERS IS NULL) THEN
        CALL ED_UPLOADS.SP_DETECTER_NOUVEAUX_FICHIERS(:P_STAGE, :P_FORCER);
        SELECT $1 INTO :v_liste FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
        v_det := PARSE_JSON(v_liste);
        IF (NOT v_det:a_traiter::BOOLEAN) THEN
            RETURN OBJECT_CONSTRUCT('statut', 'RIEN_A_TRAITER', 'detection', v_det);
        END IF;
    ELSE
        v_liste := P_FICHIERS;
    END IF;

    CALL ED_UPLOADS.SP_LANCER_CHARGEMENT(:P_STAGE, :v_liste, :P_DRY_RUN, FALSE);
    SELECT $1 INTO :v_ch FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
    v_plan := v_ch:archivage;

    rs := (SELECT f.VALUE:fichier::VARCHAR AS FICHIER, f.VALUE:id_execution::VARCHAR AS ID_EXECUTION,
                  f.VALUE:source::VARCHAR AS SOURCE, f.VALUE:motif::VARCHAR AS MOTIF, f.VALUE:cible::VARCHAR AS CIBLE
             FROM TABLE(FLATTEN(INPUT => :v_plan)) f
            WHERE f.VALUE:archivable::BOOLEAN
            ORDER BY f.INDEX);
    FOR e IN rs DO
        v_fichier := e.FICHIER;
        v_id      := e.ID_EXECUTION;
        v_src     := e.SOURCE;
        v_motif   := e.MOTIF;
        v_cible   := e.CIBLE;
        v_sql := 'CALL ' || P_PROC_ARCHIVE || '(?, ?, ?, ?, ?)';
        EXECUTE IMMEDIATE :v_sql USING (v_src, v_motif, v_date, v_cible, v_mode);
        SELECT $1 INTO :v_res FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
        v_resultats := ARRAY_APPEND(v_resultats, OBJECT_CONSTRUCT('fichier', v_fichier, 'id_execution', v_id,
                                                                  'cible', v_cible, 'resultat', v_res));
    END FOR;

    v_ch_txt  := TO_JSON(v_ch);
    v_res_txt := TO_JSON(v_resultats);
    CALL ED_UPLOADS.SP_BILAN_TRAITEMENT(:P_STAGE, :v_ch_txt, :v_res_txt, :P_ERREUR_SI_KO);
    SELECT $1 INTO :v_bilan FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

    RETURN OBJECT_INSERT(OBJECT_INSERT(v_ch, 'bilan', v_bilan), 'detection_complete', v_det);
EXCEPTION
    WHEN OTHER THEN
        RETURN OBJECT_CONSTRUCT('statut', 'EXCEPTION', 'sqlcode', SQLCODE, 'message', SQLERRM);
END;
$$;

-- Table existante (mode OVERWRITE) ; TEST_DET_AP (mode APPEND) sera créée par le premier chargement
CREATE TABLE ED_UPLOADS.TEST_DET_OW (ID NUMBER(10,0) NOT NULL, NOM VARCHAR(50));

-- ---------------------------------------------------------------------
-- 2. Règles de test (motifs relatifs à la racine du stage, sous-dossiers acceptés)
-- ---------------------------------------------------------------------
INSERT INTO ED_UPLOADS.META_CHARGEMENT_FICHIER (NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE, MODE_CHARGEMENT, COMMENTAIRE)
SELECT $STAGE_TEST_N, $DOSSIER_TEST || '(.*/)?det_ow_[^/]*[.]csv', 'ED_UPLOADS.TEST_DET_OW', 'OVERWRITE', 'TEST DETECTION table existante, OVERWRITE'
UNION ALL
SELECT $STAGE_TEST_N, $DOSSIER_TEST || '(.*/)?det_ap_[^/]*[.]csv', 'ED_UPLOADS.TEST_DET_AP', 'APPEND', 'TEST DETECTION table absente, APPEND';

-- ---------------------------------------------------------------------
-- 3. Dépôt initial
--    2 fichiers à charger, 1 fichier sans règle, et 2 fichiers qui correspondent aux règles mais doivent
--    être ignorés : un dans archives/, un dans _conversion_chgt/
-- ---------------------------------------------------------------------
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ow_01.csv', 'ID;NOM\n1;Alpha\n2;Beta\n');
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ap_01.csv', 'CODE;QTE\nX;1\nY;2\n');
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_inconnu.txt', 'aucune regle\n');
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/archives/20200101/ancien/det_ow_00.csv', 'ID;NOM\n9;Archive\n');
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/_conversion_chgt/ancien/det_ow_98.csv', 'ID;NOM\n9;Conversion\n');

-- ---------------------------------------------------------------------
-- 4. Passages successifs (comme le DAG toutes les 30 minutes)
--    Arguments de TEST_DET_APPELER : stage, fichiers, simulation, erreur si KO, forcer, procédure d'archivage
-- ---------------------------------------------------------------------
-- T01 : simulation : 2 fichiers à charger, rien n'est écrit ni déplacé
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, TRUE, FALSE, FALSE, $PROC_ARCHIVE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T01', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T02 : vrai passage : les 2 fichiers sont chargés puis archivés par SP_ARCHIVE_LOT
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, FALSE, $PROC_ARCHIVE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T02', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T03 : rien de nouveau
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, FALSE, $PROC_ARCHIVE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T03', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T04 : fichier en erreur (colonne NOM absente) : refusé, reste à la racine
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ow_02_ko.csv', 'ID\n1\n');
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, FALSE, $PROC_ARCHIVE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T04', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T05 : même fichier en erreur, pas redéposé : il n'est pas rechargé
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, FALSE, $PROC_ARCHIVE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T05', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T06 : P_FORCER : le fichier en erreur est rechargé quand même ; mode Airflow, le bilan lève -20001
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, TRUE, TRUE, $PROC_ARCHIVE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T06', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T07 : nouveau fichier valide de la même table : chargé seul (le fichier en erreur est sauté), archivé
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ow_03.csv', 'ID;NOM\n3;Gamma\n4;Delta\n');
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, FALSE, $PROC_ARCHIVE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T07', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T08 : le fichier en erreur est redéposé corrigé (même nom) : rechargé, archivé
CALL SYSTEM$WAIT(2);
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ow_02_ko.csv', 'ID;NOM\n2;Corrige\n');
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, FALSE, $PROC_ARCHIVE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T08', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T09 : P_FORCER sur un fichier déjà chargé (ligne de log CHARGE simulée, postérieure au dépôt) : rechargé, archivé
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ow_06.csv', 'ID;NOM\n6;Zeta\n');
INSERT INTO ED_UPLOADS.LOG_CHARGEMENT_FICHIER
    (ID_EXECUTION, STAGE, NOM_FICHIER, TABLE_CIBLE, MODE_CHARGEMENT, MODE_SIMULATION, STATUT, NB_LIGNES_FICHIER,
     NB_LIGNES_TABLE_FINALE, MESSAGE, DT_DEBUT, DT_FIN)
SELECT 'TEST-DETECTION-FORCAGE', $STAGE_TEST_N, 'tests_detection/det_ow_06.csv',
       CURRENT_DATABASE() || '.ED_UPLOADS.TEST_DET_OW', 'OVERWRITE', FALSE, 'CHARGE', 1, 1,
       'TEST : chargement simule, fichier a forcer',
       DATEADD('minute', 5, ED_UPLOADS.FN_CHGT_MAINTENANT()), DATEADD('minute', 5, ED_UPLOADS.FN_CHGT_MAINTENANT());
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, TRUE, $PROC_ARCHIVE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T09', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T10 : deux fichiers de la même table, dont un en erreur : l'un ERREUR, l'autre ANNULE, les deux restent
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ow_04.csv', 'ID;NOM\n4;Delta\n');
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ow_04_ko.csv', 'ID\n1\n');
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, FALSE, $PROC_ARCHIVE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T10', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T11 : le fichier annulé est repris (seul), le fichier en erreur non redéposé est sauté
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, FALSE, $PROC_ARCHIVE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T11', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T12 : même nom redéposé en mode APPEND : nouvelle version, chargée (pas de DEJA_CHARGE) puis archivée
CALL SYSTEM$WAIT(2);
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ap_01.csv', 'CODE;QTE\nZ;3\nW;4\n');
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, FALSE, $PROC_ARCHIVE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T12', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T13 : fichier déjà chargé dont l'archivage a échoué (ligne de log CHARGE simulée, ancienne forme sans taille ni
--       date de dépôt) : archivé sans être rechargé
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ow_05.csv', 'ID;NOM\n5;Epsilon\n');
INSERT INTO ED_UPLOADS.LOG_CHARGEMENT_FICHIER
    (ID_EXECUTION, STAGE, NOM_FICHIER, TABLE_CIBLE, MODE_CHARGEMENT, MODE_SIMULATION, STATUT, NB_LIGNES_FICHIER,
     NB_LIGNES_TABLE_FINALE, MESSAGE, DT_DEBUT, DT_FIN)
SELECT 'TEST-DETECTION-ARCHIVAGE', $STAGE_TEST_N, 'tests_detection/det_ow_05.csv',
       CURRENT_DATABASE() || '.ED_UPLOADS.TEST_DET_OW', 'OVERWRITE', FALSE, 'CHARGE', 1, 1,
       'TEST : chargement simule, archivage a reprendre',
       DATEADD('minute', 5, ED_UPLOADS.FN_CHGT_MAINTENANT()), DATEADD('minute', 5, ED_UPLOADS.FN_CHGT_MAINTENANT());
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, FALSE, $PROC_ARCHIVE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T13', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T14 : nom avec espace et parenthèses : chargé, mais pas archivable par SP_ARCHIVE_LOT (avertissement)
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ow_09 (copie).csv', 'ID;NOM\n9;Iota\n');
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, TRUE, FALSE, $PROC_ARCHIVE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T14', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T15 : ce fichier n'est plus proposé (ni rechargé, ni archivé)
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, FALSE, $PROC_ARCHIVE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T15', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T16 : archivage en échec (simulé) : fichier chargé, laissé en place ; mode Airflow, le bilan lève -20004
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ow_10.csv', 'ID;NOM\n10;Kappa\n');
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, TRUE, FALSE, 'ED_UPLOADS.TEST_DET_ARCHIVE_KO');
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T16', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T17 : run suivant : le fichier n'est pas rechargé, seul l'archivage est refait (et réussit)
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, TRUE, FALSE, $PROC_ARCHIVE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T17', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T18 : P_STAGE mal formé : exception -20003
CALL ED_UPLOADS.TEST_DET_APPELER('MON_STAGE', NULL, FALSE, TRUE, FALSE, $PROC_ARCHIVE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T18', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T19 : lancement manuel avec un nom de fichier : pas de détection, seul ce fichier est chargé et archivé ;
--       det_ow_08.csv, déposé en même temps, reste à la racine
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ow_07.csv', 'ID;NOM\n7;Eta\n');
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ow_08.csv', 'ID;NOM\n8;Theta\n');
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, ' tests_detection/det_ow_07.csv ', FALSE, TRUE, FALSE, $PROC_ARCHIVE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T19', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T20 : lancement manuel avec un fichier d'un autre stage : exception -20006
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, '@AUTRE_BASE.AUTRE_SCHEMA.AUTRE_STAGE/x.csv', FALSE, TRUE, FALSE, $PROC_ARCHIVE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T20', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T21 : lancement avec une liste vide : rien à faire
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, '  ', FALSE, TRUE, FALSE, $PROC_ARCHIVE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T21', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- ---------------------------------------------------------------------
-- 5. Résultats
-- ---------------------------------------------------------------------
-- 5.1 Attendu / obtenu par passage : RESULTAT = OK partout (21 lignes)
--     A_CHARGER..ARCHIVER_SEUL : retour de SP_LANCER_CHARGEMENT ; ARCHIVES_OK, NON_ARCH : bilan ;
--     SANS_REGLE, ERR_INCH : détection (NULL en lancement manuel ou en exception)
WITH ATTENDU (NUM_TEST, CAS, STATUT, A_CHARGER, CHARGES, EN_ERREUR, ANNULES, ARCHIVER_SEUL, ARCHIVES_OK, NON_ARCH,
              SANS_REGLE, ERR_INCH, SQLCODE) AS (
    SELECT * FROM VALUES
    ('T01', 'Simulation, 2 nouveaux fichiers, archives/ et _conversion_chgt/ ignores', 'SIMULATION_OK', 2,    0,    0,    0,    0,    0,    0,    1,    0, NULL),
    ('T02', 'Chargement et archivage des 2 fichiers',                                 'SUCCES', 2,    2,    0,    0,    0,    2,    0,    1,    0, NULL),
    ('T03', 'Rien de nouveau',                                                        'RIEN_A_TRAITER', NULL, NULL, NULL, NULL, NULL, NULL, NULL,    1,    0, NULL),
    ('T04', 'Fichier en erreur, reste a la racine',                                   'ECHEC', 1,    0,    1,    0,    0,    0,    0,    1,    0, NULL),
    ('T05', 'Fichier en erreur non redepose : pas recharge',                          'RIEN_A_TRAITER', NULL, NULL, NULL, NULL, NULL, NULL, NULL,    1,    1, NULL),
    ('T06', 'P_FORCER : recharge, bilan en mode Airflow : exception -20001',          'EXCEPTION', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,-20001),
    ('T07', 'Nouveau fichier charge seul, fichier en erreur saute',                   'SUCCES', 1,    1,    0,    0,    0,    1,    0,    1,    1, NULL),
    ('T08', 'Fichier en erreur redepose corrige : recharge et archive',               'SUCCES', 1,    1,    0,    0,    0,    1,    0,    1,    0, NULL),
    ('T09', 'P_FORCER : deja charge, recharge quand meme',                            'SUCCES', 1,    1,    0,    0,    0,    1,    0,    1,    0, NULL),
    ('T10', 'Un fichier en erreur, un annule : les deux restent',                     'ECHEC', 2,    0,    1,    1,    0,    0,    0,    1,    0, NULL),
    ('T11', 'Annule repris seul, erreur non redeposee sautee',                        'SUCCES', 1,    1,    0,    0,    0,    1,    0,    1,    1, NULL),
    ('T12', 'APPEND, meme nom redepose : recharge',                                   'SUCCES', 1,    1,    0,    0,    0,    1,    0,    1,    1, NULL),
    ('T13', 'Deja charge, archivage a reprendre : archive sans recharger',            'SUCCES', 0,    0,    0,    0,    1,    1,    0,    1,    1, NULL),
    ('T14', 'Nom non supporte par SP_ARCHIVE_LOT : charge, laisse en place',          'SUCCES', 1,    1,    0,    0,    0,    0,    1,    1,    1, NULL),
    ('T15', 'Fichier non archivable : plus propose',                                  'RIEN_A_TRAITER', NULL, NULL, NULL, NULL, NULL, NULL, NULL,    1,    1, NULL),
    ('T16', 'Archivage en echec : bilan en mode Airflow : exception -20004',          'EXCEPTION', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,-20004),
    ('T17', 'Run suivant : archivage refait sans recharger',                          'SUCCES', 0,    0,    0,    0,    1,    1,    0,    1,    1, NULL),
    ('T18', 'P_STAGE mal forme : exception -20003',                                   'EXCEPTION', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,-20003),
    ('T19', 'Lancement manuel d''un fichier, sans detection',                         'SUCCES', 1,    1,    0,    0,    0,    1,    0, NULL, NULL, NULL),
    ('T20', 'Lancement manuel, fichier d''un autre stage : exception -20006',         'EXCEPTION', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,-20006),
    ('T21', 'Lancement avec une liste vide',                                          'AUCUN_FICHIER', 0,    0,    0,    0,    0,    0,    0, NULL, NULL, NULL)
),
OBTENU AS (
    SELECT NUM_TEST, RESULTAT,
           COALESCE(RESULTAT:detection, RESULTAT:detection_complete) AS DET
      FROM ED_UPLOADS.TEST_DET_RESULTATS
)
SELECT a.NUM_TEST, a.CAS, a.STATUT AS STATUT_ATTENDU, o.RESULTAT:statut::VARCHAR AS STATUT_OBTENU,
       IFF(o.RESULTAT:statut::VARCHAR = a.STATUT
           AND EQUAL_NULL(o.RESULTAT:nb_fichiers_a_charger::NUMBER, a.A_CHARGER)
           AND EQUAL_NULL(o.RESULTAT:nb_fichiers_charges::NUMBER, a.CHARGES)
           AND EQUAL_NULL(o.RESULTAT:nb_fichiers_en_erreur::NUMBER, a.EN_ERREUR)
           AND EQUAL_NULL(o.RESULTAT:nb_fichiers_annules::NUMBER, a.ANNULES)
           AND EQUAL_NULL(o.RESULTAT:nb_fichiers_a_archiver_seulement::NUMBER, a.ARCHIVER_SEUL)
           AND EQUAL_NULL(o.RESULTAT:bilan:nb_archives_ok::NUMBER, a.ARCHIVES_OK)
           AND EQUAL_NULL(o.RESULTAT:bilan:nb_non_archivables::NUMBER, a.NON_ARCH)
           AND COALESCE(o.RESULTAT:bilan:nb_archivages_ko::NUMBER, 0) = 0
           AND EQUAL_NULL(o.DET:nb_fichiers_sans_regle::NUMBER, a.SANS_REGLE)
           AND EQUAL_NULL(o.DET:nb_fichiers_en_erreur_inchanges::NUMBER, a.ERR_INCH)
           AND EQUAL_NULL(o.RESULTAT:sqlcode::NUMBER, a.SQLCODE), 'OK', 'KO') AS RESULTAT,
       o.RESULTAT AS JSON_OBTENU
  FROM ATTENDU a
  LEFT JOIN OBTENU o ON o.NUM_TEST = a.NUM_TEST
 ORDER BY a.NUM_TEST;

-- 5.2 Contenu des tables
-- TEST_DET_OW : 1 ligne (7 Eta), chargée par le lancement manuel de T19 (OVERWRITE) ; 8 Theta absent (pas demandé)
SELECT * FROM ED_UPLOADS.TEST_DET_OW ORDER BY ID;
-- TEST_DET_AP : 4 lignes (X, Y en T02 puis Z, W en T12)
SELECT * FROM ED_UPLOADS.TEST_DET_AP ORDER BY CODE;

-- 5.3 Fichiers restants : à la racine de tests_detection/, det_inconnu.txt, det_ow_04_ko.csv (en erreur),
--     det_ow_09 (copie).csv (non archivable) et det_ow_08.csv (pas demandé en T19) ;
--     archives/AAAAMMJJ/<id_execution>/ : det_ow_01, det_ap_01 (2 versions, 2 dossiers), det_ow_03, det_ow_02_ko, det_ow_06,
--     det_ow_04, det_ow_05, det_ow_10, det_ow_07, et l'ancien det_ow_00 ; _conversion_chgt/ contient toujours det_ow_98
EXECUTE IMMEDIATE $ORDRE_LIST;

-- 5.4 Chemin d'archive (ou échec, ou NON ARCHIVE), taille et date de dépôt notés dans les logs
SELECT ID_EXECUTION, NOM_FICHIER, STATUT, TAILLE_FICHIER_DEPOT, DT_DEPOT_FICHIER, CHEMIN_RANGEMENT, MESSAGE
  FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER
 WHERE STAGE = $STAGE_TEST_N AND STARTSWITH(NOM_FICHIER, $DOSSIER_TEST)
 ORDER BY DT_DEBUT;

-- ---------------------------------------------------------------------
-- 6. Fin : règles et procédures de test supprimées (une règle TEST laissée active ferait charger les
--    fichiers de tests_detection/ par le DAG si celui-ci traite tout le stage)
-- ---------------------------------------------------------------------
DELETE FROM ED_UPLOADS.META_CHARGEMENT_FICHIER WHERE COMMENTAIRE LIKE 'TEST DETECTION %';
DROP PROCEDURE IF EXISTS ED_UPLOADS.TEST_DET_DEPOSER(VARCHAR, VARCHAR, VARCHAR);
DROP PROCEDURE IF EXISTS ED_UPLOADS.TEST_DET_ARCHIVE_KO(VARCHAR, VARCHAR, VARCHAR, VARCHAR, VARCHAR);
DROP PROCEDURE IF EXISTS ED_UPLOADS.TEST_DET_APPELER(VARCHAR, VARCHAR, BOOLEAN, BOOLEAN, BOOLEAN, VARCHAR);
