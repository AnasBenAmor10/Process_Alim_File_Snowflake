-- =====================================================================
-- TESTS AIRFLOW - SP_DETECTER_NOUVEAUX_FICHIERS et SP_LANCER_CHARGEMENT : détection, lancement direct,
--                 reprise des erreurs, archivage, forçage
--
-- Prérequis : sql/01 à sql/04 puis airflow/sql/ED_UPLOADS_AIRFLOW.sql déployés. Indépendant de tests/01 et tests/02.
-- Tout se passe dans le sous-dossier tests_detection/ d'un stage existant : les procédures sont appelées avec
-- P_STAGE = '<stage>/tests_detection', elles ne voient donc rien d'autre du stage.
-- Chaque passage fait comme le DAG : sans nom de fichier, détection puis lancement avec le JSON de la détection ;
-- avec des noms, lancement direct.
-- Objets de test : tables TEST_DET_*, procédures TEST_DET_* (supprimées en fin de script),
-- règles 'TEST DETECTION ...' (supprimées en fin de script).
-- Lancer le script en entier (Run All), puis lire les résultats de la section 5 : RESULTAT = OK partout.
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA ED_UPLOADS;

-- >>> À RENSEIGNER : ton stage existant (interne, nom complet, sans @)
SET STAGE_TEST = 'BD_LEGACY_SDD_C3.BSPOC.MON_STAGE_EXISTANT';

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

-- Fait comme le DAG et rend l'exception éventuelle au lieu de la lever :
--   P_FICHIERS NULL : SP_DETECTER_NOUVEAUX_FICHIERS puis SP_LANCER_CHARGEMENT avec son JSON
--   P_FICHIERS rempli : SP_LANCER_CHARGEMENT directement avec ces noms
CREATE OR REPLACE PROCEDURE ED_UPLOADS.TEST_DET_APPELER(P_STAGE VARCHAR, P_FICHIERS VARCHAR, P_DRY_RUN BOOLEAN,
                                                       P_ERREUR_SI_KO BOOLEAN, P_FORCER BOOLEAN)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    v_liste VARCHAR;
    v_res   VARIANT;
BEGIN
    IF (P_FICHIERS IS NULL) THEN
        CALL ED_UPLOADS.SP_DETECTER_NOUVEAUX_FICHIERS(:P_STAGE, :P_FORCER);
        SELECT $1 INTO :v_liste FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
    ELSE
        v_liste := P_FICHIERS;
    END IF;
    CALL ED_UPLOADS.SP_LANCER_CHARGEMENT(:P_STAGE, :v_liste, :P_DRY_RUN, :P_ERREUR_SI_KO);
    SELECT $1 INTO :v_res FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
    RETURN v_res;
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
-- 4. Passages successifs (comme Airflow toutes les 15 minutes)
-- ---------------------------------------------------------------------
-- T01 : simulation : 2 fichiers à charger, rien n'est écrit ni déplacé
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, TRUE, FALSE, FALSE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T01', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T02 : vrai passage : les 2 fichiers sont chargés puis archivés
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, FALSE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T02', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T03 : rien de nouveau
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, FALSE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T03', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T04 : fichier en erreur (colonne NOM absente) : refusé, reste à la racine
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ow_02_ko.csv', 'ID\n1\n');
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, FALSE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T04', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T05 : le dernier état du fichier est ERREUR : il est retraité
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, FALSE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T05', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T06 : mode Airflow (P_ERREUR_SI_KO = TRUE) : exception -20001
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, TRUE, FALSE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T06', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T07 : fichier valide de la même table que le fichier en erreur : ANNULE, reste à la racine
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ow_03.csv', 'ID;NOM\n3;Gamma\n4;Delta\n');
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, FALSE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T07', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T08 : fichier en erreur retiré (corrigé à la source) : le fichier annulé est chargé et archivé
SET ORDRE_REMOVE_KO = (SELECT 'REMOVE ''@' || $STAGE_TEST_N || '/tests_detection/det_ow_02_ko.csv''');
EXECUTE IMMEDIATE $ORDRE_REMOVE_KO;
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, FALSE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T08', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T09 : plus rien à charger
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, FALSE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T09', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T10 : même nom redéposé en mode APPEND : nouvelle version, chargée (pas de DEJA_CHARGE) puis archivée
CALL SYSTEM$WAIT(2);
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ap_01.csv', 'CODE;QTE\nZ;3\nW;4\n');
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, FALSE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T10', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T11 : fichier déjà chargé dont le déplacement a échoué (simulé par une ligne de log CHARGE postérieure
--       au dépôt) : archivé sans être rechargé
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ow_05.csv', 'ID;NOM\n5;Epsilon\n');
INSERT INTO ED_UPLOADS.LOG_CHARGEMENT_FICHIER
    (ID_EXECUTION, STAGE, NOM_FICHIER, TABLE_CIBLE, MODE_CHARGEMENT, MODE_SIMULATION, STATUT, NB_LIGNES_FICHIER,
     NB_LIGNES_TABLE_FINALE, MESSAGE, DT_DEBUT, DT_FIN)
SELECT 'TEST-DETECTION-ARCHIVAGE', $STAGE_TEST_N, 'tests_detection/det_ow_05.csv',
       CURRENT_DATABASE() || '.ED_UPLOADS.TEST_DET_OW', 'OVERWRITE', FALSE, 'CHARGE', 1, 1,
       'TEST : chargement simule, deplacement a reprendre',
       DATEADD('minute', 5, ED_UPLOADS.FN_CHGT_MAINTENANT()), DATEADD('minute', 5, ED_UPLOADS.FN_CHGT_MAINTENANT());
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, FALSE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T11', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T12 : même situation que T11, avec P_FORCER = TRUE : le fichier est rechargé, puis archivé
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ow_06.csv', 'ID;NOM\n6;Zeta\n');
INSERT INTO ED_UPLOADS.LOG_CHARGEMENT_FICHIER
    (ID_EXECUTION, STAGE, NOM_FICHIER, TABLE_CIBLE, MODE_CHARGEMENT, MODE_SIMULATION, STATUT, NB_LIGNES_FICHIER,
     NB_LIGNES_TABLE_FINALE, MESSAGE, DT_DEBUT, DT_FIN)
SELECT 'TEST-DETECTION-FORCAGE', $STAGE_TEST_N, 'tests_detection/det_ow_06.csv',
       CURRENT_DATABASE() || '.ED_UPLOADS.TEST_DET_OW', 'OVERWRITE', FALSE, 'CHARGE', 1, 1,
       'TEST : chargement simule, fichier a forcer',
       DATEADD('minute', 5, ED_UPLOADS.FN_CHGT_MAINTENANT()), DATEADD('minute', 5, ED_UPLOADS.FN_CHGT_MAINTENANT());
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, NULL, FALSE, FALSE, TRUE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T12', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T13 : P_STAGE mal formé : exception -20003
CALL ED_UPLOADS.TEST_DET_APPELER('MON_STAGE', NULL, FALSE, TRUE, FALSE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T13', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T14 : lancement manuel avec un nom de fichier : pas de détection, seul ce fichier est chargé et archivé ;
--       det_ow_08.csv, déposé en même temps, reste à la racine
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ow_07.csv', 'ID;NOM\n7;Eta\n');
CALL ED_UPLOADS.TEST_DET_DEPOSER($STAGE_TEST_N, 'tests_detection/det_ow_08.csv', 'ID;NOM\n8;Theta\n');
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, ' tests_detection/det_ow_07.csv ', FALSE, FALSE, FALSE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T14', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T15 : lancement manuel avec un fichier d'un autre stage : exception -20006
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, '@AUTRE_BASE.AUTRE_SCHEMA.AUTRE_STAGE/x.csv', FALSE, TRUE, FALSE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T15', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- T16 : lancement avec une liste vide : rien à faire
CALL ED_UPLOADS.TEST_DET_APPELER($P_STAGE_TEST, '  ', FALSE, TRUE, FALSE);
INSERT INTO ED_UPLOADS.TEST_DET_RESULTATS SELECT 'T16', $1, CURRENT_TIMESTAMP() FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

-- ---------------------------------------------------------------------
-- 5. Résultats
-- ---------------------------------------------------------------------
-- 5.1 Attendu / obtenu par passage : RESULTAT = OK partout (16 lignes)
WITH ATTENDU (NUM_TEST, CAS, STATUT, A_CHARGER, CHARGES, EN_ERREUR, ANNULES, ARCHIVES, ARCHIVER_SEUL, SANS_REGLE, SQLCODE) AS (
    SELECT * FROM VALUES
    ('T01', 'Simulation, 2 nouveaux fichiers, archives/ et _conversion_chgt/ ignores', 'SIMULATION_OK', 2, 0, 0, 0, 0, 0, 1, NULL),
    ('T02', 'Chargement et archivage des 2 fichiers',                                 'SUCCES',        2, 2, 0, 0, 2, 0, 1, NULL),
    ('T03', 'Rien de nouveau',                                                        'AUCUN_FICHIER', 0, 0, 0, 0, 0, 0, 1, NULL),
    ('T04', 'Fichier en erreur, reste a la racine',                                   'ECHEC',         1, 0, 1, 0, 0, 0, 1, NULL),
    ('T05', 'Dernier etat ERREUR : retraite',                                         'ECHEC',         1, 0, 1, 0, 0, 0, 1, NULL),
    ('T06', 'Mode Airflow : exception -20001',                                        'EXCEPTION',     NULL, NULL, NULL, NULL, NULL, NULL, NULL, -20001),
    ('T07', 'Fichier valide annule par le fichier en erreur',                         'ECHEC',         2, 0, 1, 1, 0, 0, 1, NULL),
    ('T08', 'Fichier en erreur retire : le fichier annule est charge',                'SUCCES',        1, 1, 0, 0, 1, 0, 1, NULL),
    ('T09', 'Plus rien a charger',                                                    'AUCUN_FICHIER', 0, 0, 0, 0, 0, 0, 1, NULL),
    ('T10', 'APPEND, meme nom redepose : recharge',                                   'SUCCES',        1, 1, 0, 0, 1, 0, 1, NULL),
    ('T11', 'Deja charge, deplacement a reprendre : archive sans recharger',          'SUCCES',        0, 0, 0, 0, 1, 1, 1, NULL),
    ('T12', 'P_FORCER : deja charge, recharge quand meme',                            'SUCCES',        1, 1, 0, 0, 1, 0, 1, NULL),
    ('T13', 'P_STAGE mal forme : exception -20003',                                   'EXCEPTION',     NULL, NULL, NULL, NULL, NULL, NULL, NULL, -20003),
    ('T14', 'Lancement manuel d''un fichier, sans detection',                         'SUCCES',        1, 1, 0, 0, 1, 0, NULL, NULL),
    ('T15', 'Lancement manuel, fichier d''un autre stage : exception -20006',         'EXCEPTION',     NULL, NULL, NULL, NULL, NULL, NULL, NULL, -20006),
    ('T16', 'Lancement avec une liste vide',                                          'AUCUN_FICHIER', 0, 0, 0, 0, 0, 0, NULL, NULL)
)
SELECT a.NUM_TEST, a.CAS, a.STATUT AS STATUT_ATTENDU, r.RESULTAT:statut::VARCHAR AS STATUT_OBTENU,
       IFF(r.RESULTAT:statut::VARCHAR = a.STATUT
           AND EQUAL_NULL(r.RESULTAT:nb_fichiers_a_charger::NUMBER, a.A_CHARGER)
           AND EQUAL_NULL(r.RESULTAT:nb_fichiers_charges::NUMBER, a.CHARGES)
           AND EQUAL_NULL(r.RESULTAT:nb_fichiers_en_erreur::NUMBER, a.EN_ERREUR)
           AND EQUAL_NULL(r.RESULTAT:nb_fichiers_annules::NUMBER, a.ANNULES)
           AND EQUAL_NULL(r.RESULTAT:nb_fichiers_archives::NUMBER, a.ARCHIVES)
           AND EQUAL_NULL(r.RESULTAT:nb_fichiers_a_archiver_seulement::NUMBER, a.ARCHIVER_SEUL)
           AND EQUAL_NULL(r.RESULTAT:detection:nb_fichiers_sans_regle::NUMBER, a.SANS_REGLE)
           AND EQUAL_NULL(r.RESULTAT:sqlcode::NUMBER, a.SQLCODE)
           AND COALESCE(r.RESULTAT:nb_deplacements_ko::NUMBER, 0) = 0, 'OK', 'KO') AS RESULTAT,
       r.RESULTAT AS JSON_OBTENU
  FROM ATTENDU a
  LEFT JOIN ED_UPLOADS.TEST_DET_RESULTATS r ON r.NUM_TEST = a.NUM_TEST
 ORDER BY a.NUM_TEST;

-- 5.2 Contenu des tables
-- TEST_DET_OW : 1 ligne (7 Eta), chargée par le lancement manuel de T14 (OVERWRITE) ; 8 Theta absent (pas demandé)
SELECT * FROM ED_UPLOADS.TEST_DET_OW ORDER BY ID;
-- TEST_DET_AP : 4 lignes (X, Y en T02 puis Z, W en T10)
SELECT * FROM ED_UPLOADS.TEST_DET_AP ORDER BY CODE;

-- 5.3 Fichiers restants : à la racine de tests_detection/, det_inconnu.txt et det_ow_08.csv ; archives/ contient
--     det_ow_01, det_ap_01 (2 versions, 2 dossiers), det_ow_03, det_ow_05, det_ow_06, det_ow_07, et l'ancien det_ow_00
--     ; det_ow_08.csv est encore à la racine (T14 ne l'a pas demandé)
--     ; _conversion_chgt/ contient toujours det_ow_98
EXECUTE IMMEDIATE $ORDRE_LIST;

-- 5.4 Chemin d'archive noté dans les logs
SELECT ID_EXECUTION, NOM_FICHIER, STATUT, CHEMIN_RANGEMENT, MESSAGE
  FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER
 WHERE STAGE = $STAGE_TEST_N AND STARTSWITH(NOM_FICHIER, $DOSSIER_TEST)
 ORDER BY DT_DEBUT;

-- ---------------------------------------------------------------------
-- 6. Fin : règles et procédures de test supprimées (une règle TEST laissée active ferait charger les
--    fichiers de tests_detection/ par le DAG si celui-ci traite tout le stage)
-- ---------------------------------------------------------------------
DELETE FROM ED_UPLOADS.META_CHARGEMENT_FICHIER WHERE COMMENTAIRE LIKE 'TEST DETECTION %';
DROP PROCEDURE IF EXISTS ED_UPLOADS.TEST_DET_DEPOSER(VARCHAR, VARCHAR, VARCHAR);
DROP PROCEDURE IF EXISTS ED_UPLOADS.TEST_DET_APPELER(VARCHAR, VARCHAR, BOOLEAN, BOOLEAN, BOOLEAN);
