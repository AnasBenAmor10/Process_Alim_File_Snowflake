-- =====================================================================
-- 03 - Exemple d'utilisation
-- NOM_TABLE / stage / fichiers ci-dessous sont des exemples à remplacer.
-- =====================================================================

-- 1) Déclarer une règle : les fichiers clients_*.csv du stage STG_CLIENT remplacent la table CLIENT
--    (la table CLIENT existe déjà : colonnes dans l'ordre du fichier, puis NOM_FICHIER et DT_INSERT)
INSERT INTO BD_LEGACY_SDD_C3.BSPOC.META_TABLE_FICHIER
    (NOM_TABLE, PATTERN, NOM_STAGE, MODE_CHARGEMENT, TYPE_FICHIER, SEPARATEUR, SKIP_HEADER,
     FIELD_OPTIONALLY_ENCLOSED_BY, NULL_IF, SCHEMA_BD, ACTIF, ON_ERROR)
VALUES
    ('CLIENT', '.*clients_.*\\.csv', 'BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT', 'TRUNCATE', 'CSV', ';', 1,
     '"', TRUE, 'BSPOC', TRUE, 'ABORT_STATEMENT');

-- 2) Simulation : indique quels fichiers seraient chargés et dans quelle table (rien n'est chargé)
--    UN SEUL appel pour toute la liste d'Airflow, tous stages confondus :
--    chaque fichier porte son stage ('@STAGE/chemin/fichier')
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(
    ARRAY_CONSTRUCT('@BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT/clients_20261215.csv',
                    '@BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT/clients_20261216.csv',
                    '@BD_LEGACY_SDD_C3.BSPOC.STG_COMMANDE/commandes_20261215.csv',
                    '@BD_LEGACY_SDD_C3.BSPOC.STG_COMMANDE/inconnu.txt'),
    NULL,   -- P_STAGE : stage par défaut, inutile quand chaque fichier porte son stage
    TRUE);  -- P_DRY_RUN

-- 3) Chargement réel : même appel, P_DRY_RUN = FALSE
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(
    ARRAY_CONSTRUCT('@BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT/clients_20261215.csv',
                    '@BD_LEGACY_SDD_C3.BSPOC.STG_COMMANDE/commandes_20261215.csv'));

-- Formes acceptées pour chaque élément de la liste :
--   '@BD.SCHEMA.STAGE/chemin/fichier.csv'                          (chemin complet, recommandé)
--   {"stage": "BD.SCHEMA.STAGE", "fichier": "chemin/fichier.csv"}  (objet)
--   'chemin/fichier.csv'                                           (relatif : utilise alors P_STAGE)
-- Appel type depuis Airflow : la liste arrive telle quelle, en JSON
-- CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(
--     PARSE_JSON('["@BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT/clients_20261215.csv",
--                  "@BD_LEGACY_SDD_C3.BSPOC.STG_COMMANDE/commandes_20261215.csv"]')::ARRAY);
--   - succès : retourne un JSON {run_id, statut, nb_charges, nb_erreurs, total_lignes, ...}
--   - échec  : lève une exception (la tâche Airflow passe en échec) ; passer P_ERREUR_SI_KO = FALSE
--              en 4e paramètre pour toujours recevoir le JSON.

-- 4) Suivi
SELECT * FROM BD_LEGACY_SDD_C3.BSPOC.LOG_RUN ORDER BY DT_DEBUT DESC LIMIT 20;

SELECT NOM_FICHIER, TABLE_CIBLE, STATUT, LIGNES_PARSEES, LIGNES_CHARGEES, LIGNES_ERREUR, MESSAGE
FROM BD_LEGACY_SDD_C3.BSPOC.LOG_FICHIER
WHERE RUN_ID = '<RUN_ID>'
ORDER BY DT_DEBUT;

-- Fichiers déjà traités (pour qu'Airflow ne les renvoie pas)
SELECT * FROM BD_LEGACY_SDD_C3.BSPOC.V_FICHIERS_CHARGES;
