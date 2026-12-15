# Process_Alim_File_Snowflake

Chargement automatisé de fichiers (stage Snowflake) vers des tables, piloté par une table de paramétrage. Une procédure génère et active les tasks dédiées à partir de `META_TABLE_FICHIER`.

Tous les objets sont créés dans `BD_LEGACY_SDD_C3.BSPOC`.

## Contenu

| Fichier | Rôle |
| --- | --- |
| [`docs/MECANISME.md`](docs/MECANISME.md) | Documentation détaillée du mécanisme |
| [`sql/01_tables.sql`](sql/01_tables.sql) | Tables `META_TABLE_FICHIER` (paramétrage) et `META_GEN_LOG` (journal) |
| [`sql/02_vue_v_ome_tsk_copie.sql`](sql/02_vue_v_ome_tsk_copie.sql) | Vue qui génère le `CREATE TASK` de chaque flux |
| [`sql/03_procedure_sp_gen_tasks_copie.sql`](sql/03_procedure_sp_gen_tasks_copie.sql) | Procédure `SP_GEN_TASKS_COPIE` : crée, active, journalise |
| [`sql/04_exemple_utilisation.sql`](sql/04_exemple_utilisation.sql) | Exemple : task racine, déclaration d'un flux, appels |
| [`sql/05_procedure_sp_gen_script_tasks.sql`](sql/05_procedure_sp_gen_script_tasks.sql) | Procédure `SP_GEN_SCRIPT_TASKS` : retourne le script des tasks à copier, sans rien créer |

## Démarrage rapide

1. Exécuter les scripts `sql/01` à `sql/03` dans l'ordre.
2. Créer la task racine et déclarer un flux dans `META_TABLE_FICHIER` (voir `sql/04`).
3. `CALL BD_LEGACY_SDD_C3.BSPOC.SP_GEN_TASKS_COPIE('BSPOC', NULL, TRUE);` puis relire `META_GEN_LOG` (mode `DRY_RUN`).
4. `CALL BD_LEGACY_SDD_C3.BSPOC.SP_GEN_TASKS_COPIE('BSPOC', NULL, FALSE);` pour créer et activer les tasks.

Les scripts n'ont pas encore été exécutés sur Snowflake : commencer par le `DRY_RUN`.
