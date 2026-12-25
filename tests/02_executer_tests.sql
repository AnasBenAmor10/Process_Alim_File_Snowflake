-- =====================================================================
-- TESTS 02 - Règles de test, appels de la procédure et comparaison attendu / obtenu
--
-- Version 3 tables (vue V_CHARGEMENT_EXECUTION). Prérequis : sql/01 à sql/04 déployés, puis tests/01_deposer_fichiers.sql exécuté.
-- Tables préfixées TEST_CHGT_, règles nommées 'TEST ...', fichiers limités au sous-dossier
-- tests_chargement/ du stage : rien d'autre n'est touché.
-- Lancer le script en entier (Run All), puis lire les résultats des requêtes de la section 4.
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA ED_UPLOADS;

-- >>> À RENSEIGNER : ton stage existant (interne, nom complet, sans @), le même que dans tests/01.
SET STAGE_TEST = 'BD_LEGACY_SDD_C3.BSPOC.MON_STAGE_EXISTANT';

SET STAGE_TEST_N = (SELECT UPPER(LTRIM(TRIM($STAGE_TEST), '@')));
SET DOSSIER_TEST = 'tests_chargement/';

-- ---------------------------------------------------------------------
-- 1. Nettoyage des tests précédents
-- ---------------------------------------------------------------------
DELETE FROM ED_UPLOADS.LOG_CHARGEMENT_ERREUR
 WHERE (STAGE = $STAGE_TEST_N AND STARTSWITH(NOM_FICHIER, $DOSSIER_TEST))
    OR TABLE_CIBLE LIKE CURRENT_DATABASE() || '.ED_UPLOADS.TEST_CHGT_%';
DELETE FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER
 WHERE STAGE = $STAGE_TEST_N AND STARTSWITH(NOM_FICHIER, $DOSSIER_TEST);
DELETE FROM ED_UPLOADS.META_CHARGEMENT_FICHIER
 WHERE COMMENTAIRE LIKE 'TEST %' AND STARTSWITH(PATTERN_FICHIER, $DOSSIER_TEST);
DROP TABLE IF EXISTS ED_UPLOADS.TEST_CHGT_CLIENT;
DROP TABLE IF EXISTS ED_UPLOADS.TEST_CHGT_PRODUIT;
DROP TABLE IF EXISTS ED_UPLOADS.TEST_CHGT_VENTE;
DROP TABLE IF EXISTS ED_UPLOADS.TEST_CHGT_STOCK;
DROP TABLE IF EXISTS ED_UPLOADS.TEST_CHGT_MOUVEMENT;
DROP TABLE IF EXISTS ED_UPLOADS.TEST_CHGT_CONFIG;
DROP TABLE IF EXISTS ED_UPLOADS.TEST_CHGT_COMMANDE;
DROP TABLE IF EXISTS ED_UPLOADS.TEST_CHGT_DOUBLON;

-- Tables existantes avant chargement (les autres seront créées par la procédure)
CREATE TABLE TEST_CHGT_CLIENT (
    ID             NUMBER(10,0) NOT NULL,
    NOM            VARCHAR(50),
    DATE_NAISSANCE DATE,
    MONTANT        NUMBER(10,2),
    NOM_FICHIER    VARCHAR(1000),
    DT_INSERT      TIMESTAMP_NTZ
);
INSERT INTO ED_UPLOADS.TEST_CHGT_CLIENT (ID, NOM) VALUES (999, 'Ligne existante avant les tests');

CREATE TABLE TEST_CHGT_STOCK (
    CODE        VARCHAR(10),
    QUANTITE    NUMBER(10,0),
    NOM_FICHIER VARCHAR(1000),
    DT_INSERT   TIMESTAMP_NTZ
);

CREATE TABLE TEST_CHGT_COMMANDE (
    ID            NUMBER(10,0) NOT NULL,
    LIBELLE       VARCHAR(30),
    MONTANT       NUMBER(10,2),
    DATE_COMMANDE DATE
);

-- ---------------------------------------------------------------------
-- 2. Règles de test
-- ---------------------------------------------------------------------
INSERT INTO ED_UPLOADS.META_CHARGEMENT_FICHIER
    (NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE, SEPARATEUR, LIGNE_ENTETE, FEUILLE_XLSX, MODE_CHARGEMENT, OPTIONS, COMMENTAIRE)
SELECT $STAGE_TEST_N, $DOSSIER_TEST || 'clients_.*[.]csv', 'ED_UPLOADS.TEST_CHGT_CLIENT', ';', 1, NULL, 'OVERWRITE',
       PARSE_JSON('{"separateur_decimal": ",", "format_date": "DD/MM/YYYY", "seuil_lignes_rejetees": 50}'),
       'TEST clients : table existante, jusqu''a 50 % de lignes ecartees (fichiers de 1 a 3 lignes)'
UNION ALL
SELECT $STAGE_TEST_N, $DOSSIER_TEST || 'produits_.*[.]csv', 'ED_UPLOADS.TEST_CHGT_PRODUIT', ',', 1, NULL, 'OVERWRITE',
       PARSE_JSON('{"typage_creation": "INFERE"}'), 'TEST produits : table absente, types deduits'
UNION ALL
SELECT $STAGE_TEST_N, $DOSSIER_TEST || 'ventes_.*[.]xlsx', 'ED_UPLOADS.TEST_CHGT_VENTE', ';', 3, 'Ventes', 'OVERWRITE',
       PARSE_JSON('{"typage_creation": "INFERE"}'), 'TEST ventes : XLSX avec titre'
UNION ALL
SELECT $STAGE_TEST_N, $DOSSIER_TEST || 'stock_.*[.]csv', 'ED_UPLOADS.TEST_CHGT_STOCK', ';', 0, NULL, 'OVERWRITE',
       NULL, 'TEST stock : sans en-tete'
UNION ALL
SELECT $STAGE_TEST_N, $DOSSIER_TEST || 'mouvements_.*[.]csv', 'ED_UPLOADS.TEST_CHGT_MOUVEMENT', ';', 2, NULL, 'APPEND',
       NULL, 'TEST mouvements : APPEND, ligne de titre'
UNION ALL
-- Règle volontairement mal renseignée (clé OPTIONS inconnue) : doit sortir CONFIG_INVALIDE
SELECT $STAGE_TEST_N, $DOSSIER_TEST || 'config_.*[.]csv', 'ED_UPLOADS.TEST_CHGT_CONFIG', ';', 1, NULL, 'OVERWRITE',
       PARSE_JSON('{"encodgae": "UTF8"}'), 'TEST config : cle mal orthographiee'
UNION ALL
-- Seuil de lignes écartées par défaut (5 %)
SELECT $STAGE_TEST_N, $DOSSIER_TEST || 'commandes_.*[.]csv', 'ED_UPLOADS.TEST_CHGT_COMMANDE', ';', 1, NULL, 'OVERWRITE',
       PARSE_JSON('{"separateur_decimal": ",", "format_date": "DD/MM/YYYY"}'), 'TEST commandes : table existante, seuil par defaut 5 %'
UNION ALL
-- Deux règles pour les mêmes fichiers : doivent sortir AMBIGU
SELECT $STAGE_TEST_N, $DOSSIER_TEST || 'doublon_.*[.]csv', 'ED_UPLOADS.TEST_CHGT_DOUBLON', ';', 1, NULL, 'OVERWRITE',
       NULL, 'TEST doublon : regle 1'
UNION ALL
SELECT $STAGE_TEST_N, $DOSSIER_TEST || 'doublon_[0-9]+_.*[.]csv', 'ED_UPLOADS.TEST_CHGT_DOUBLON', ';', 1, NULL, 'OVERWRITE',
       NULL, 'TEST doublon : regle 2';

-- ---------------------------------------------------------------------
-- 3. Appels (P_ERREUR_SI_KO = FALSE : la procédure rend son JSON même en cas d'erreur)
--    Un appel par cas, car les fichiers d'une même table sont chargés en tout ou rien.
-- ---------------------------------------------------------------------
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_01_ok.csv'), NULL, FALSE, FALSE);
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_02_colonne_manquante.csv'), NULL, FALSE, FALSE);
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_03_colonne_en_plus.csv'), NULL, FALSE, FALSE);
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_04_ordre_change.csv'), NULL, FALSE, FALSE);
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_05_type_change.csv'), NULL, FALSE, FALSE);
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_06_vide.csv'), NULL, FALSE, FALSE);
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_07_valeur_nulle.csv'), NULL, FALSE, FALSE);
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_08_lignes_mal_formees.csv'), NULL, FALSE, FALSE);
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_09_longueur.csv'), NULL, FALSE, FALSE);
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_10_decimales.csv'), NULL, FALSE, FALSE);
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_11_entete_libre_ligne_vide.csv'), NULL, FALSE, FALSE);
-- 12 : deux fichiers de la même table dans le même appel, l'un KO => l'autre ANNULE, table inchangée
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_12a_ok.csv',
                                                                '@' || $STAGE_TEST_N || '/tests_chargement/clients_12b_ko.csv'), NULL, FALSE, FALSE);
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/produits_13_table_absente.csv'), NULL, FALSE, FALSE);
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/ventes_14_xlsx_avec_titre.xlsx'), NULL, FALSE, FALSE);
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/ventes_15_feuille_absente.xlsx'), NULL, FALSE, FALSE);
-- 16 : forme relative + P_STAGE
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT($DOSSIER_TEST || 'stock_16_sans_entete.csv'), $STAGE_TEST_N, FALSE, FALSE);
-- 17 : APPEND, même fichier deux fois => le 2e appel le marque DEJA_CHARGE (pas de doublon)
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/mouvements_17_append.csv'), NULL, FALSE, FALSE);
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/mouvements_17_append.csv'), NULL, FALSE, FALSE);
-- 18 : forme objet, fichier sans règle
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT(OBJECT_CONSTRUCT('stage', $STAGE_TEST_N, 'fichier', $DOSSIER_TEST || 'inconnu_18.txt')), NULL, FALSE, FALSE);
-- 19 : simulation (P_DRY_RUN = TRUE) : contrôles complets, table finale non modifiée
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_19_simulation.csv'), NULL, TRUE, FALSE);
-- 20 : règle mal renseignée (clé OPTIONS inconnue) => CONFIG_INVALIDE, rien n'est créé
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/config_20_cle_inconnue.csv'), NULL, FALSE, FALSE);
-- 21 à 24 : lignes écartées, seuil par défaut 5 % (table TEST_CHGT_COMMANDE)
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/commandes_21_partiel_sous_seuil.csv'), NULL, FALSE, FALSE);
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/commandes_22_seuil_depasse.csv'), NULL, FALSE, FALSE);
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/commandes_23_ligne_illisible.csv'), NULL, FALSE, FALSE);
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/commandes_24_plusieurs_defauts.csv'), NULL, FALSE, FALSE);
-- 25 : deux règles correspondent au fichier
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/doublon_25_ambigu.csv'), NULL, FALSE, FALSE);

-- ---------------------------------------------------------------------
-- 4. Résultats
-- ---------------------------------------------------------------------
-- 4.1 Attendu / obtenu, un cas par ligne : la colonne RESULTAT doit valoir OK partout
WITH ATTENDU (NUM_TEST, FICHIER, CAS, STATUT_ATTENDU, CODE_ATTENDU, MESSAGE_CONTIENT) AS (
    SELECT * FROM VALUES
    ('01', 'clients_01_ok.csv',                      'CSV conforme',                                 'CHARGE',                    NULL, NULL),
    ('02', 'clients_02_colonne_manquante.csv',       'Colonne de la table absente du fichier',       'ERREUR',                    'COLONNE_MANQUANTE', NULL),
    ('03', 'clients_03_colonne_en_plus.csv',         'Colonne en plus dans le fichier',              'CHARGE_AVEC_AVERTISSEMENT', 'COLONNE_EN_PLUS', NULL),
    ('04', 'clients_04_ordre_change.csv',            'Ordre des colonnes change',                    'ERREUR',                    'ORDRE_COLONNES_CHANGE', NULL),
    ('05', 'clients_05_type_change.csv',             'Type incompatible, toutes les lignes',         'ERREUR',                    'TYPE_INCOMPATIBLE', NULL),
    ('06', 'clients_06_vide.csv',                    'Fichier sans donnees',                         'ERREUR',                    'FICHIER_VIDE', NULL),
    ('07', 'clients_07_valeur_nulle.csv',            'NOT NULL vide, 1 ligne ecartee sur 2',         'CHARGE_AVEC_AVERTISSEMENT', 'VALEUR_NULLE_INTERDITE', NULL),
    ('08', 'clients_08_lignes_mal_formees.csv',      '2 lignes ecartees sur 3, au-dela de 50 %',     'ERREUR',                    'TROP_DE_LIGNES_ECARTEES', NULL),
    ('09', 'clients_09_longueur.csv',                'Texte trop long, toutes les lignes',           'ERREUR',                    'LONGUEUR_DEPASSEE', NULL),
    ('10', 'clients_10_decimales.csv',               'Decimales en trop, toutes les lignes',         'ERREUR',                    'DECIMALES_EN_TROP', NULL),
    ('11', 'clients_11_entete_libre_ligne_vide.csv', 'En-tete accents/espaces/BOM + lignes vides',  'CHARGE_AVEC_AVERTISSEMENT', 'LIGNES_VIDES', NULL),
    ('12a', 'clients_12a_ok.csv',                    'Fichier valide, autre fichier KO',             'ANNULE',                    NULL, NULL),
    ('12b', 'clients_12b_ko.csv',                    'Fichier KO dans un lot',                       'ERREUR',                    'COLONNE_MANQUANTE', NULL),
    ('13', 'produits_13_table_absente.csv',          'Table absente creee (types deduits)',          'CHARGE',                    'TABLE_CREEE', NULL),
    ('14', 'ventes_14_xlsx_avec_titre.xlsx',         'XLSX converti, titre avant en-tete',           'CHARGE',                    'TABLE_CREEE', NULL),
    ('15', 'ventes_15_feuille_absente.xlsx',         'XLSX sans la feuille attendue',                'ERREUR',                    'CONVERSION_XLSX', NULL),
    ('16', 'stock_16_sans_entete.csv',               'Sans en-tete, par position',                   'CHARGE',                    NULL, NULL),
    ('17', 'mouvements_17_append.csv',               'APPEND rejoue (2e appel)',                     'DEJA_CHARGE',               NULL, NULL),
    ('18', 'inconnu_18.txt',                         'Aucune regle',                                 'NON_RECONNU',               'FICHIER_NON_RECONNU', NULL),
    ('19', 'clients_19_simulation.csv',              'Simulation',                                   'A_CHARGER',                 NULL, NULL),
    ('20', 'config_20_cle_inconnue.csv',             'Cle OPTIONS mal orthographiee',                'ERREUR',                    'CONFIG_INVALIDE', NULL),
    ('21', 'commandes_21_partiel_sous_seuil.csv',    '1 ligne en defaut sur 40 (2,5 %)',             'CHARGE_AVEC_AVERTISSEMENT', 'TYPE_INCOMPATIBLE',      '39 ligne(s) chargee(s) sur 40'),
    ('22', 'commandes_22_seuil_depasse.csv',         '2 lignes en defaut sur 20 (10 %)',             'ERREUR',                    'TROP_DE_LIGNES_ECARTEES', 'Erreurs : TROP_DE_LIGNES_ECARTEES'),
    ('23', 'commandes_23_ligne_illisible.csv',       '1 ligne illisible par COPY sur 40',            'CHARGE_AVEC_AVERTISSEMENT', 'LIGNES_REJETEES',        '39 ligne(s) chargee(s)'),
    ('24', 'commandes_24_plusieurs_defauts.csv',     '3 lignes en defaut sur 100 (3 %)',             'CHARGE_AVEC_AVERTISSEMENT', 'LONGUEUR_DEPASSEE',      '97 ligne(s) chargee(s) sur 100'),
    ('25', 'doublon_25_ambigu.csv',                  'Deux regles correspondent',                    'AMBIGU',                    'FICHIER_AMBIGU',         'Plusieurs regles actives')
),
OBTENU AS (
    SELECT *
      FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER
     WHERE STAGE = $STAGE_TEST_N AND STARTSWITH(NOM_FICHIER, $DOSSIER_TEST)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY NOM_FICHIER ORDER BY DT_DEBUT DESC) = 1
),
CODES AS (
    -- TABLE_CREEE n'est plus une ligne du log des anomalies : on le lit dans LOG_CHARGEMENT_FICHIER
    SELECT o.NOM_FICHIER,
           NULLIF(ARRAY_TO_STRING(ARRAY_CONSTRUCT_COMPACT(
               NULLIF(LISTAGG(DISTINCT e.CODE_ANOMALIE, ', '), ''),
               IFF(BOOLOR_AGG(o.TABLE_CREEE), 'TABLE_CREEE', NULL)), ', '), '') AS CODES_OBTENUS
      FROM OBTENU o
      LEFT JOIN ED_UPLOADS.LOG_CHARGEMENT_ERREUR e
        ON e.ID_EXECUTION = o.ID_EXECUTION AND (e.NOM_FICHIER = o.NOM_FICHIER OR e.NOM_FICHIER IS NULL)
     GROUP BY o.NOM_FICHIER
)
SELECT a.NUM_TEST, a.CAS, a.FICHIER, a.STATUT_ATTENDU, o.STATUT AS STATUT_OBTENU, a.CODE_ATTENDU, c.CODES_OBTENUS,
       o.NB_LIGNES_FICHIER, o.NB_LIGNES_TABLE_FINALE, o.ECART_LIGNES, a.MESSAGE_CONTIENT, o.MESSAGE,
       IFF(o.STATUT = a.STATUT_ATTENDU
           AND (a.CODE_ATTENDU IS NULL OR CONTAINS(COALESCE(c.CODES_OBTENUS, ''), a.CODE_ATTENDU))
           AND (a.MESSAGE_CONTIENT IS NULL OR CONTAINS(COALESCE(o.MESSAGE, ''), a.MESSAGE_CONTIENT)), 'OK', 'KO') AS RESULTAT
  FROM ATTENDU a
  LEFT JOIN OBTENU o ON o.NOM_FICHIER = $DOSSIER_TEST || a.FICHIER
  LEFT JOIN CODES  c ON c.NOM_FICHIER = $DOSSIER_TEST || a.FICHIER
 ORDER BY a.NUM_TEST;

-- 4.2 Contenu des tables finales
-- TEST_CHGT_CLIENT : 2 lignes attendues (dernier chargement réussi = test 11 ; tests 12 et 19 ne l'ont pas modifiée)
SELECT NOM_FICHIER, COUNT(*) AS NB_LIGNES FROM ED_UPLOADS.TEST_CHGT_CLIENT GROUP BY NOM_FICHIER;
-- TEST_CHGT_PRODUIT : 3 lignes ; types attendus CODE_PRODUIT VARCHAR, LIBELLE VARCHAR, PRIX NUMBER(38,2), STOCK NUMBER(38,0),
--                     DATE_CREATION DATE, ACTIF BOOLEAN, et rien d'autre (pas de colonne technique sur une table créée)
SELECT * FROM ED_UPLOADS.TEST_CHGT_PRODUIT;
DESCRIBE TABLE ED_UPLOADS.TEST_CHGT_PRODUIT;
-- TEST_CHGT_VENTE : 3 lignes ; DATE_VENTE DATE, MAGASIN VARCHAR, MONTANT NUMBER(38,2), QUANTITE NUMBER(38,0)
SELECT * FROM ED_UPLOADS.TEST_CHGT_VENTE;
DESCRIBE TABLE ED_UPLOADS.TEST_CHGT_VENTE;
-- TEST_CHGT_STOCK : 3 lignes (A01/15, A02/0, A03/7)
SELECT * FROM ED_UPLOADS.TEST_CHGT_STOCK;
-- TEST_CHGT_MOUVEMENT : 2 lignes (et non 4 : le 2e appel a été ignoré)
SELECT COUNT(*) AS NB_LIGNES_ATTENDU_2 FROM ED_UPLOADS.TEST_CHGT_MOUVEMENT;
-- TEST_CHGT_COMMANDE : 97 lignes (dernier chargement = test 24) ; IDs 20, 50 et 80 absents
SELECT COUNT(*) AS NB_LIGNES_ATTENDU_97, COUNT_IF(ID IN (20, 50, 80)) AS NB_ECARTEES_PRESENTES_ATTENDU_0
  FROM ED_UPLOADS.TEST_CHGT_COMMANDE;

-- 4.3 Détail des anomalies des tests
SELECT NOM_FICHIER, NIVEAU, CODE_ANOMALIE, COLONNE, NB_LIGNES, NUMERO_LIGNE, EXEMPLE_VALEUR, MESSAGE
  FROM ED_UPLOADS.LOG_CHARGEMENT_ERREUR
 WHERE (STAGE = $STAGE_TEST_N AND STARTSWITH(NOM_FICHIER, $DOSSIER_TEST))
    OR (STAGE IS NULL AND TABLE_CIBLE LIKE CURRENT_DATABASE() || '.ED_UPLOADS.TEST_CHGT_%')
 ORDER BY DT_ANOMALIE, ID_ANOMALIE;

-- 4.4 Exécutions
SELECT ID_EXECUTION, STATUT, NB_FICHIERS_RECUS, NB_FICHIERS_CHARGES, NB_FICHIERS_EN_ERREUR, NB_FICHIERS_ANNULES,
       NB_FICHIERS_DEJA_CHARGES, NB_FICHIERS_NON_RECONNUS, NB_LIGNES_CHARGEES, DUREE_SECONDES
  FROM ED_UPLOADS.V_CHARGEMENT_EXECUTION
 WHERE ID_EXECUTION IN (SELECT ID_EXECUTION FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER
                         WHERE STARTSWITH(NOM_FICHIER, $DOSSIER_TEST))
 ORDER BY DT_DEBUT;

-- 5. Test du mode Airflow (P_ERREUR_SI_KO = TRUE, valeur par défaut) : cet appel DOIT échouer
--    avec l'erreur -20001, après avoir tout journalisé.
-- CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_02_colonne_manquante.csv'));
