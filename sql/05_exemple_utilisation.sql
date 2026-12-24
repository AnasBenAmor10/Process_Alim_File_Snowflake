-- =====================================================================
-- 05 - Exemple d'utilisation
-- Stages, tables et fichiers ci-dessous : exemples à remplacer.
-- Jeu de test complet et prêt à lancer : tests/01_deposer_fichiers.sql puis tests/02_executer_tests.sql
-- =====================================================================

-- 1) Déclarer une règle
--    Cas courant (CSV ';', en-tête en ligne 1, table remplacée) : 3 valeurs suffisent.
INSERT INTO BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER (NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE)
VALUES ('BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT', 'clients_[0-9]{8}[.]csv', 'BSPOC.CLIENT');

-- XLSX : feuille "Export", deux lignes de titre puis l'en-tête (en-tête en ligne 3)
INSERT INTO BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER (NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE, LIGNE_ENTETE, FEUILLE_XLSX)
VALUES ('BD_LEGACY_SDD_C3.BSPOC.STG_FINANCE', 'budget/budget_.*[.]xlsx', 'BSPOC.BUDGET', 3, 'Export');

-- Sans en-tête, tabulation, ajout (APPEND) : colonnes du fichier = colonnes de la table, dans l'ordre
INSERT INTO BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER
    (NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE, SEPARATEUR, LIGNE_ENTETE, MODE_CHARGEMENT, COMMENTAIRE)
VALUES ('BD_LEGACY_SDD_C3.BSPOC.STG_STOCK', 'mvt_.*[.]txt', 'BSPOC.MOUVEMENT_STOCK', 'TAB', 0, 'APPEND', 'Mouvements de stock');

-- Réglages rares dans OPTIONS (JSON). Snowflake refuse PARSE_JSON dans VALUES : utiliser INSERT ... SELECT.
INSERT INTO BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER (NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE, OPTIONS)
SELECT 'BD_LEGACY_SDD_C3.BSPOC.STG_FINANCE', 'compta/ecritures_.*[.]csv', 'BSPOC.ECRITURE',
       PARSE_JSON('{"encodage": "WINDOWS1252", "separateur_decimal": ",", "format_date": "DD/MM/YYYY"}');

-- Modifier une règle existante : un seul réglage
UPDATE BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER
   SET OPTIONS = OBJECT_INSERT(COALESCE(OPTIONS, OBJECT_CONSTRUCT()), 'valeurs_null', 'NULL|N/A', TRUE)
 WHERE TABLE_CIBLE = 'BSPOC.ECRITURE';

-- Voir les règles avec leurs valeurs effectives (valeurs par défaut appliquées)
SELECT ID_REGLE, ACTIF, NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE,
       COALESCE(SEPARATEUR, ';')                                     AS SEPARATEUR,
       COALESCE(LIGNE_ENTETE, 1)                                     AS LIGNE_ENTETE,
       COALESCE(MODE_CHARGEMENT, 'OVERWRITE')                        AS MODE_CHARGEMENT,
       FEUILLE_XLSX,
       COALESCE(OPTIONS:encodage::VARCHAR, 'UTF8')                   AS ENCODAGE,
       COALESCE(OPTIONS:separateur_decimal::VARCHAR, '.')            AS SEPARATEUR_DECIMAL,
       COALESCE(OPTIONS:format_date::VARCHAR, 'AUTO')                AS FORMAT_DATE,
       OPTIONS,
       COMMENTAIRE
  FROM BD_LEGACY_SDD_C3.BSPOC.META_CHARGEMENT_FICHIER
 ORDER BY ID_REGLE;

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
-- Dernières exécutions (vue calculée depuis LOG_CHARGEMENT_FICHIER)
SELECT ID_EXECUTION, DT_DEBUT, STATUT, NB_FICHIERS_RECUS, NB_FICHIERS_CHARGES, NB_FICHIERS_EN_ERREUR,
       NB_FICHIERS_ANNULES, NB_LIGNES_CHARGEES, DUREE_SECONDES
  FROM BD_LEGACY_SDD_C3.BSPOC.V_CHARGEMENT_EXECUTION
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
