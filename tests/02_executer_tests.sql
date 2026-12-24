-- =====================================================================
-- TESTS 02 - Règles de test, appels de la procédure et comparaison attendu / obtenu
--
-- Version 3 tables (vue V_CHARGEMENT_EXECUTION). Prérequis : sql/01 à sql/04 déployés, puis tests/01_deposer_fichiers.sql exécuté.
-- Tables préfixées TEST_CHGT_, règles nommées 'TEST ...', fichiers limités au sous-dossier
-- tests_chargement/ du stage : rien d'autre n'est touché.
-- Lancer le script en entier (Run All), puis lire les résultats des requêtes de la section 4.
-- =====================================================================

-- >>> À RENSEIGNER : ton stage existant (interne, nom complet, sans @), le même que dans tests/01.
SET STAGE_TEST = 'BD_LEGACY_SDD_C3.BSPOC.MON_STAGE_EXISTANT';

SET STAGE_TEST_N = (SELECT UPPER(LTRIM(TRIM($STAGE_TEST), '@')));
SET DOSSIER_TEST = 'tests_chargement/';

-- ---------------------------------------------------------------------
-- 1. Nettoyage des tests précédents
-- ---------------------------------------------------------------------
DELETE FROM BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_ERREUR
 WHERE (STAGE = $STAGE_TEST_N AND STARTSWITH(NOM_FICHIER, $DOSSIER_TEST))
    OR TABLE_CIBLE LIKE 'BD_LEGACY_SDD_C3.BSPOC.TEST_CHGT_%';
DELETE FROM BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER
 WHERE STAGE = $STAGE_TEST_N AND STARTSWITH(NOM_FICHIER, $DOSSIER_TEST);
DELETE FROM BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER
 WHERE COMMENTAIRE LIKE 'TEST %' AND STARTSWITH(PATTERN_FICHIER, $DOSSIER_TEST);
DROP TABLE IF EXISTS BD_LEGACY_SDD_C3.BSPOC.TEST_CHGT_CLIENT;
DROP TABLE IF EXISTS BD_LEGACY_SDD_C3.BSPOC.TEST_CHGT_PRODUIT;
DROP TABLE IF EXISTS BD_LEGACY_SDD_C3.BSPOC.TEST_CHGT_VENTE;
DROP TABLE IF EXISTS BD_LEGACY_SDD_C3.BSPOC.TEST_CHGT_STOCK;
DROP TABLE IF EXISTS BD_LEGACY_SDD_C3.BSPOC.TEST_CHGT_MOUVEMENT;
DROP TABLE IF EXISTS BD_LEGACY_SDD_C3.BSPOC.TEST_CHGT_CONFIG;

-- Tables existantes avant chargement (les autres seront créées par la procédure)
CREATE TABLE BD_LEGACY_SDD_C3.BSPOC.TEST_CHGT_CLIENT (
    ID             NUMBER(10,0) NOT NULL,
    NOM            VARCHAR(50),
    DATE_NAISSANCE DATE,
    MONTANT        NUMBER(10,2),
    NOM_FICHIER    VARCHAR(1000),
    DT_INSERT      TIMESTAMP_NTZ
);
INSERT INTO BD_LEGACY_SDD_C3.BSPOC.TEST_CHGT_CLIENT (ID, NOM) VALUES (999, 'Ligne existante avant les tests');

CREATE TABLE BD_LEGACY_SDD_C3.BSPOC.TEST_CHGT_STOCK (
    CODE        VARCHAR(10),
    QUANTITE    NUMBER(10,0),
    NOM_FICHIER VARCHAR(1000),
    DT_INSERT   TIMESTAMP_NTZ
);

-- ---------------------------------------------------------------------
-- 2. Règles de test
-- ---------------------------------------------------------------------
INSERT INTO BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER
    (NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE, SEPARATEUR, LIGNE_ENTETE, FEUILLE_XLSX, MODE_CHARGEMENT, OPTIONS, COMMENTAIRE)
SELECT $STAGE_TEST_N, $DOSSIER_TEST || 'clients_.*[.]csv', 'BSPOC.TEST_CHGT_CLIENT', ';', 1, NULL, 'OVERWRITE',
       PARSE_JSON('{"separateur_decimal": ",", "format_date": "DD/MM/YYYY"}'), 'TEST clients : table existante'
UNION ALL
SELECT $STAGE_TEST_N, $DOSSIER_TEST || 'produits_.*[.]csv', 'BSPOC.TEST_CHGT_PRODUIT', ',', 1, NULL, 'OVERWRITE',
       PARSE_JSON('{"typage_creation": "INFERE"}'), 'TEST produits : table absente, types deduits'
UNION ALL
SELECT $STAGE_TEST_N, $DOSSIER_TEST || 'ventes_.*[.]xlsx', 'BSPOC.TEST_CHGT_VENTE', ';', 3, 'Ventes', 'OVERWRITE',
       PARSE_JSON('{"typage_creation": "INFERE"}'), 'TEST ventes : XLSX avec titre'
UNION ALL
SELECT $STAGE_TEST_N, $DOSSIER_TEST || 'stock_.*[.]csv', 'BSPOC.TEST_CHGT_STOCK', ';', 0, NULL, 'OVERWRITE',
       NULL, 'TEST stock : sans en-tete'
UNION ALL
SELECT $STAGE_TEST_N, $DOSSIER_TEST || 'mouvements_.*[.]csv', 'BSPOC.TEST_CHGT_MOUVEMENT', ';', 2, NULL, 'APPEND',
       NULL, 'TEST mouvements : APPEND, ligne de titre'
UNION ALL
-- Règle volontairement mal renseignée (clé OPTIONS inconnue) : doit sortir CONFIG_INVALIDE
SELECT $STAGE_TEST_N, $DOSSIER_TEST || 'config_.*[.]csv', 'BSPOC.TEST_CHGT_CONFIG', ';', 1, NULL, 'OVERWRITE',
       PARSE_JSON('{"encodgae": "UTF8"}'), 'TEST config : cle mal orthographiee';

-- ---------------------------------------------------------------------
-- 3. Appels (P_ERREUR_SI_KO = FALSE : la procédure rend son JSON même en cas d'erreur)
--    Un appel par cas, car les fichiers d'une même table sont chargés en tout ou rien.
-- ---------------------------------------------------------------------
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_01_ok.csv'), NULL, FALSE, FALSE);
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_02_colonne_manquante.csv'), NULL, FALSE, FALSE);
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_03_colonne_en_plus.csv'), NULL, FALSE, FALSE);
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_04_ordre_change.csv'), NULL, FALSE, FALSE);
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_05_type_change.csv'), NULL, FALSE, FALSE);
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_06_vide.csv'), NULL, FALSE, FALSE);
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_07_valeur_nulle.csv'), NULL, FALSE, FALSE);
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_08_lignes_mal_formees.csv'), NULL, FALSE, FALSE);
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_09_longueur.csv'), NULL, FALSE, FALSE);
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_10_decimales.csv'), NULL, FALSE, FALSE);
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_11_entete_libre_ligne_vide.csv'), NULL, FALSE, FALSE);
-- 12 : deux fichiers de la même table dans le même appel, l'un KO => l'autre ANNULE, table inchangée
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_12a_ok.csv',
                                                                '@' || $STAGE_TEST_N || '/tests_chargement/clients_12b_ko.csv'), NULL, FALSE, FALSE);
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/produits_13_table_absente.csv'), NULL, FALSE, FALSE);
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/ventes_14_xlsx_avec_titre.xlsx'), NULL, FALSE, FALSE);
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/ventes_15_feuille_absente.xlsx'), NULL, FALSE, FALSE);
-- 16 : forme relative + P_STAGE
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT($DOSSIER_TEST || 'stock_16_sans_entete.csv'), $STAGE_TEST_N, FALSE, FALSE);
-- 17 : APPEND, même fichier deux fois => le 2e appel le marque DEJA_CHARGE (pas de doublon)
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/mouvements_17_append.csv'), NULL, FALSE, FALSE);
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/mouvements_17_append.csv'), NULL, FALSE, FALSE);
-- 18 : forme objet, fichier sans règle
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT(OBJECT_CONSTRUCT('stage', $STAGE_TEST_N, 'fichier', $DOSSIER_TEST || 'inconnu_18.txt')), NULL, FALSE, FALSE);
-- 19 : simulation (P_DRY_RUN = TRUE) : contrôles complets, table finale non modifiée
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_19_simulation.csv'), NULL, TRUE, FALSE);
-- 20 : règle mal renseignée (clé OPTIONS inconnue) => CONFIG_INVALIDE, rien n'est créé
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/config_20_cle_inconnue.csv'), NULL, FALSE, FALSE);

-- ---------------------------------------------------------------------
-- 4. Résultats
-- ---------------------------------------------------------------------
-- 4.1 Attendu / obtenu, un cas par ligne : la colonne RESULTAT doit valoir OK partout
WITH ATTENDU (NUM_TEST, FICHIER, CAS, STATUT_ATTENDU, CODE_ATTENDU) AS (
    SELECT * FROM VALUES
    ('01', 'clients_01_ok.csv',                      'CSV conforme',                                 'CHARGE',                    NULL),
    ('02', 'clients_02_colonne_manquante.csv',       'Colonne de la table absente du fichier',       'ERREUR',                    'COLONNE_MANQUANTE'),
    ('03', 'clients_03_colonne_en_plus.csv',         'Colonne en plus dans le fichier',              'CHARGE_AVEC_AVERTISSEMENT', 'COLONNE_EN_PLUS'),
    ('04', 'clients_04_ordre_change.csv',            'Ordre des colonnes change',                    'ERREUR',                    'ORDRE_COLONNES_CHANGE'),
    ('05', 'clients_05_type_change.csv',             'Valeurs incompatibles avec le type',          'ERREUR',                    'TYPE_INCOMPATIBLE'),
    ('06', 'clients_06_vide.csv',                    'Fichier sans donnees',                         'ERREUR',                    'FICHIER_VIDE'),
    ('07', 'clients_07_valeur_nulle.csv',            'Vide dans une colonne NOT NULL',               'ERREUR',                    'VALEUR_NULLE_INTERDITE'),
    ('08', 'clients_08_lignes_mal_formees.csv',      'Nombre de champs incoherent',                  'ERREUR',                    'LIGNES_MAL_FORMEES'),
    ('09', 'clients_09_longueur.csv',                'Texte plus long que la colonne',               'ERREUR',                    'LONGUEUR_DEPASSEE'),
    ('10', 'clients_10_decimales.csv',               'Plus de decimales que la colonne',             'ERREUR',                    'DECIMALES_EN_TROP'),
    ('11', 'clients_11_entete_libre_ligne_vide.csv', 'En-tete accents/espaces/BOM + lignes vides',  'CHARGE_AVEC_AVERTISSEMENT', 'LIGNES_VIDES'),
    ('12a', 'clients_12a_ok.csv',                    'Fichier valide, autre fichier KO',             'ANNULE',                    NULL),
    ('12b', 'clients_12b_ko.csv',                    'Fichier KO dans un lot',                       'ERREUR',                    'COLONNE_MANQUANTE'),
    ('13', 'produits_13_table_absente.csv',          'Table absente creee (types deduits)',          'CHARGE',                    'TABLE_CREEE'),
    ('14', 'ventes_14_xlsx_avec_titre.xlsx',         'XLSX converti, titre avant en-tete',           'CHARGE',                    'TABLE_CREEE'),
    ('15', 'ventes_15_feuille_absente.xlsx',         'XLSX sans la feuille attendue',                'ERREUR',                    'CONVERSION_XLSX'),
    ('16', 'stock_16_sans_entete.csv',               'Sans en-tete, par position',                   'CHARGE',                    NULL),
    ('17', 'mouvements_17_append.csv',               'APPEND rejoue (2e appel)',                     'DEJA_CHARGE',               NULL),
    ('18', 'inconnu_18.txt',                         'Aucune regle',                                 'NON_RECONNU',               'FICHIER_NON_RECONNU'),
    ('19', 'clients_19_simulation.csv',              'Simulation',                                   'A_CHARGER',                 NULL),
    ('20', 'config_20_cle_inconnue.csv',             'Cle OPTIONS mal orthographiee',                'ERREUR',                    'CONFIG_INVALIDE')
),
OBTENU AS (
    SELECT *
      FROM BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER
     WHERE STAGE = $STAGE_TEST_N AND STARTSWITH(NOM_FICHIER, $DOSSIER_TEST)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY NOM_FICHIER ORDER BY DT_DEBUT DESC) = 1
),
CODES AS (
    SELECT o.NOM_FICHIER, LISTAGG(DISTINCT e.CODE_ANOMALIE, ', ') AS CODES_OBTENUS
      FROM OBTENU o
      JOIN BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_ERREUR e
        ON e.ID_EXECUTION = o.ID_EXECUTION AND (e.NOM_FICHIER = o.NOM_FICHIER OR e.NOM_FICHIER IS NULL)
     GROUP BY o.NOM_FICHIER
)
SELECT a.NUM_TEST, a.CAS, a.FICHIER, a.STATUT_ATTENDU, o.STATUT AS STATUT_OBTENU, a.CODE_ATTENDU, c.CODES_OBTENUS,
       o.NB_LIGNES_FICHIER, o.NB_LIGNES_TABLE_FINALE, o.ECART_LIGNES, o.MESSAGE,
       IFF(o.STATUT = a.STATUT_ATTENDU
           AND (a.CODE_ATTENDU IS NULL OR CONTAINS(COALESCE(c.CODES_OBTENUS, ''), a.CODE_ATTENDU)), 'OK', 'KO') AS RESULTAT
  FROM ATTENDU a
  LEFT JOIN OBTENU o ON o.NOM_FICHIER = $DOSSIER_TEST || a.FICHIER
  LEFT JOIN CODES  c ON c.NOM_FICHIER = $DOSSIER_TEST || a.FICHIER
 ORDER BY a.NUM_TEST;

-- 4.2 Contenu des tables finales
-- TEST_CHGT_CLIENT : 2 lignes attendues (dernier chargement réussi = test 11 ; tests 12 et 19 ne l'ont pas modifiée)
SELECT NOM_FICHIER, COUNT(*) AS NB_LIGNES FROM BD_LEGACY_SDD_C3.BSPOC.TEST_CHGT_CLIENT GROUP BY NOM_FICHIER;
-- TEST_CHGT_PRODUIT : 3 lignes ; types attendus CODE_PRODUIT VARCHAR, LIBELLE VARCHAR, PRIX NUMBER(38,2), STOCK NUMBER(38,0),
--                     DATE_CREATION DATE, ACTIF BOOLEAN, puis NOM_FICHIER, NUM_LIGNE_FICHIER, ID_EXECUTION, DT_INSERT
SELECT * FROM BD_LEGACY_SDD_C3.BSPOC.TEST_CHGT_PRODUIT;
DESCRIBE TABLE BD_LEGACY_SDD_C3.BSPOC.TEST_CHGT_PRODUIT;
-- TEST_CHGT_VENTE : 3 lignes ; DATE_VENTE DATE, MAGASIN VARCHAR, MONTANT NUMBER(38,2), QUANTITE NUMBER(38,0)
SELECT * FROM BD_LEGACY_SDD_C3.BSPOC.TEST_CHGT_VENTE;
DESCRIBE TABLE BD_LEGACY_SDD_C3.BSPOC.TEST_CHGT_VENTE;
-- TEST_CHGT_STOCK : 3 lignes (A01/15, A02/0, A03/7)
SELECT * FROM BD_LEGACY_SDD_C3.BSPOC.TEST_CHGT_STOCK;
-- TEST_CHGT_MOUVEMENT : 2 lignes (et non 4 : le 2e appel a été ignoré)
SELECT COUNT(*) AS NB_LIGNES_ATTENDU_2 FROM BD_LEGACY_SDD_C3.BSPOC.TEST_CHGT_MOUVEMENT;

-- 4.3 Détail des anomalies des tests
SELECT NOM_FICHIER, NIVEAU, CODE_ANOMALIE, COLONNE, NB_LIGNES, NUMERO_LIGNE, EXEMPLE_VALEUR, MESSAGE
  FROM BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_ERREUR
 WHERE (STAGE = $STAGE_TEST_N AND STARTSWITH(NOM_FICHIER, $DOSSIER_TEST))
    OR (STAGE IS NULL AND TABLE_CIBLE LIKE 'BD_LEGACY_SDD_C3.BSPOC.TEST_CHGT_%')
 ORDER BY DT_ANOMALIE, ID_ANOMALIE;

-- 4.4 Exécutions
SELECT ID_EXECUTION, STATUT, NB_FICHIERS_RECUS, NB_FICHIERS_CHARGES, NB_FICHIERS_EN_ERREUR, NB_FICHIERS_ANNULES,
       NB_FICHIERS_DEJA_CHARGES, NB_FICHIERS_NON_RECONNUS, NB_LIGNES_CHARGEES, DUREE_SECONDES
  FROM BD_LEGACY_SDD_C3.BSPOC.V_CHARGEMENT_EXECUTION
 WHERE ID_EXECUTION IN (SELECT ID_EXECUTION FROM BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER
                         WHERE STARTSWITH(NOM_FICHIER, $DOSSIER_TEST))
 ORDER BY DT_DEBUT;

-- 5. Test du mode Airflow (P_ERREUR_SI_KO = TRUE, valeur par défaut) : cet appel DOIT échouer
--    avec l'erreur -20001, après avoir tout journalisé.
-- CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@' || $STAGE_TEST_N || '/tests_chargement/clients_02_colonne_manquante.csv'));
