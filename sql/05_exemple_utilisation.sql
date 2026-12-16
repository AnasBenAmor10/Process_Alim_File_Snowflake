-- =====================================================================
-- 05 - Exemple d'utilisation
-- Stages, tables et fichiers ci-dessous : exemples à remplacer.
-- Jeu de test complet et prêt à lancer : tests/01_deposer_fichiers.sql puis tests/02_executer_tests.sql
-- =====================================================================

-- 1) Déclarer une règle : les fichiers clients_AAAAMMJJ.csv du stage STG_CLIENT remplacent la table CLIENT
INSERT INTO BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER
    (NOM_REGLE, NOM_STAGE, PATTERN_FICHIER, SEPARATEUR, AVEC_ENTETE, NB_LIGNES_A_IGNORER,
     SCHEMA_CIBLE, TABLE_CIBLE, MODE_CHARGEMENT)
VALUES
    ('Clients quotidiens', 'BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT', 'clients_[0-9]{8}[.]csv', ';', TRUE, 1,
     'BSPOC', 'CLIENT', 'OVERWRITE');

-- Règle XLSX : feuille "Export", deux lignes de titre puis l'en-tête (=> 3 lignes à ignorer),
-- table créée au premier chargement avec des types déduits des données
INSERT INTO BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER
    (NOM_REGLE, NOM_STAGE, PATTERN_FICHIER, AVEC_ENTETE, NB_LIGNES_A_IGNORER, NOM_FEUILLE_XLSX,
     SCHEMA_CIBLE, TABLE_CIBLE, MODE_CHARGEMENT, CREER_TABLE_SI_ABSENTE, TYPAGE_CREATION)
VALUES
    ('Budget mensuel', 'BD_LEGACY_SDD_C3.BSPOC.STG_FINANCE', 'budget/budget_.*[.]xlsx', TRUE, 3, 'Export',
     'BSPOC', 'BUDGET', 'OVERWRITE', TRUE, 'INFERE');

-- Règle sans en-tête, ajout (APPEND) : colonnes du fichier = colonnes de la table, dans l'ordre
INSERT INTO BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER
    (NOM_REGLE, NOM_STAGE, PATTERN_FICHIER, SEPARATEUR, AVEC_ENTETE, NB_LIGNES_A_IGNORER,
     SCHEMA_CIBLE, TABLE_CIBLE, MODE_CHARGEMENT, CREER_TABLE_SI_ABSENTE)
VALUES
    ('Mouvements de stock', 'BD_LEGACY_SDD_C3.BSPOC.STG_STOCK', 'mvt_.*[.]txt', 'TAB', FALSE, 0,
     'BSPOC', 'MOUVEMENT_STOCK', 'APPEND', FALSE);

-- 2) Simulation : tous les contrôles, aucune écriture en table finale
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(
    ARRAY_CONSTRUCT('@BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT/clients_20261216.csv',
                    '@BD_LEGACY_SDD_C3.BSPOC.STG_FINANCE/budget/budget_2026_12.xlsx'),
    NULL,    -- P_STAGE (stage par défaut des chemins relatifs)
    TRUE);   -- P_DRY_RUN

-- 3) Chargement réel (appel type Airflow : la liste arrive en JSON)
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(
    PARSE_JSON('["@BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT/clients_20261216.csv",
                 "@BD_LEGACY_SDD_C3.BSPOC.STG_FINANCE/budget/budget_2026_12.xlsx"]')::ARRAY);
--   succès : JSON {id_execution, statut, nb_fichiers_charges, nb_lignes_chargees, ...}
--   échec  : exception -20001 (la tâche Airflow échoue) après journalisation complète ;
--            P_ERREUR_SI_KO = FALSE (4e paramètre) pour toujours recevoir le JSON.
--   P_FORCER = TRUE (5e paramètre) : recharge en APPEND un fichier déjà chargé.

-- Formes acceptées pour chaque élément de la liste :
--   '@BD.SCHEMA.STAGE/chemin/fichier.csv'                          (recommandé)
--   {"stage": "BD.SCHEMA.STAGE", "fichier": "chemin/fichier.csv"}
--   'chemin/fichier.csv'                                           (relatif : utilise P_STAGE)

-- 4) Suivi
-- Dernières exécutions
SELECT ID_EXECUTION, DT_DEBUT, STATUT, NB_FICHIERS_RECUS, NB_FICHIERS_CHARGES, NB_FICHIERS_EN_ERREUR,
       NB_FICHIERS_ANNULES, NB_LIGNES_CHARGEES, MESSAGE
  FROM BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_EXECUTION
 ORDER BY DT_DEBUT DESC
 LIMIT 20;

-- Fichiers d'une exécution : lignes présentes dans le fichier vs lignes écrites en table finale
SELECT NOM_FICHIER, TABLE_CIBLE, STATUT, NB_LIGNES_FICHIER, NB_LIGNES_TABLE_TEMPORAIRE, NB_LIGNES_TABLE_FINALE,
       ECART_LIGNES, NB_ERREURS, NB_AVERTISSEMENTS, MESSAGE
  FROM BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER
 WHERE ID_EXECUTION = '<ID_EXECUTION>'
 ORDER BY DT_DEBUT;

-- Erreurs et avertissements d'une exécution
SELECT NOM_FICHIER, NIVEAU, CODE_ANOMALIE, COLONNE, NB_LIGNES, NUMERO_LIGNE, EXEMPLE_VALEUR, MESSAGE
  FROM BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_ERREUR
 WHERE ID_EXECUTION = '<ID_EXECUTION>'
 ORDER BY ID_ANOMALIE;

-- Dernier statut connu de chaque fichier
SELECT *
  FROM BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER
QUALIFY ROW_NUMBER() OVER (PARTITION BY STAGE, NOM_FICHIER ORDER BY DT_DEBUT DESC) = 1
 ORDER BY DT_DEBUT DESC;

-- Fichiers déjà chargés (pour qu'Airflow ne les renvoie pas)
SELECT STAGE, NOM_FICHIER, TABLE_CIBLE, MAX(DT_FIN) AS DT_DERNIER_CHARGEMENT
  FROM BD_LEGACY_SDD_C3.BSPOC.LOG_CHARGEMENT_FICHIER
 WHERE STATUT IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT')
 GROUP BY STAGE, NOM_FICHIER, TABLE_CIBLE;
