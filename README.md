# Process_Alim_File_Snowflake

Chargement de fichiers (stage Snowflake) vers des tables, piloté par une table de paramétrage. Une procédure **retourne le script SQL des tasks** : on le copie et on l'exécute soi-même, rien n'est créé automatiquement.

Tous les objets sont créés dans `BD_LEGACY_SDD_C3.BSPOC`.

## Contenu

| Fichier | Rôle |
| --- | --- |
| [`docs/MECANISME.md`](docs/MECANISME.md) | Documentation détaillée et mise en place |
| [`sql/01_tables.sql`](sql/01_tables.sql) | Table `META_TABLE_FICHIER` (paramétrage) et exemple de chargement d'un fichier |
| [`sql/02_vue_v_ome_tsk_copie.sql`](sql/02_vue_v_ome_tsk_copie.sql) | Vue qui génère le `CREATE TASK` de chaque flux |
| [`sql/03_procedure_sp_gen_script_tasks.sql`](sql/03_procedure_sp_gen_script_tasks.sql) | Procédure `SP_GEN_SCRIPT_TASKS` : retourne le script à copier |
| [`sql/04_exemple_utilisation.sql`](sql/04_exemple_utilisation.sql) | Mise en place pas à pas |

## Mise en place

1. Exécuter `sql/01`, `sql/02` et `sql/03` dans l'ordre.
2. Créer la task racine (planning) : voir étape 2 de `sql/04`.
3. Déclarer un flux dans `META_TABLE_FICHIER` avec `IS_NEW = TRUE`.
4. `CALL BD_LEGACY_SDD_C3.BSPOC.SP_GEN_SCRIPT_TASKS('BSPOC');`
5. Copier le résultat, l'exécuter dans un worksheet.
6. Tester avec `EXECUTE TASK`, puis vérifier avec `TASK_HISTORY` et `COPY_HISTORY`.

Les scripts n'ont pas encore été exécutés sur Snowflake : relire le script généré avant de l'exécuter.
