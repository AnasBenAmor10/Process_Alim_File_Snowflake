# Process_Alim_File_Snowflake

Mécanisme Snowflake qui charge dans des tables une liste de fichiers déposés sur des stages (CSV, TXT délimité, XLSX). Airflow envoie la liste des nouveaux fichiers en un seul appel ; la procédure retrouve la règle de chaque fichier, le contrôle, le charge d'abord en **table temporaire**, puis remplace ou complète la **table finale** par `INSERT OVERWRITE` / `INSERT` seulement si tout est correct. Chaque étape est journalisée.

Tous les objets sont créés dans le schéma `ED_UPLOADS` de `BD_LEGACY_SDD_C3`. La base n'est écrite que dans les `USE` en tête des scripts : la session qui appelle la procédure (Airflow) doit avoir `BD_LEGACY_SDD_C3` comme base courante.

## Ce qui est géré

| Situation | Résultat |
| --- | --- |
| Fichier `.xlsx` / `.xlsm` | converti en CSV par une procédure Python, puis chargé comme un CSV |
| Fichier `.csv`, `.txt` délimité | lu directement (`COPY INTO`) |
| Lignes de titre avant l'en-tête, en-tête présent ou non | `LIGNE_ENTETE` dans la table de règles (`0` = pas d'en-tête) |
| Colonne de la table absente du fichier | **erreur**, rien n'est chargé |
| Colonne en plus dans le fichier | chargé, **avertissement** (colonne ignorée) |
| Ordre des colonnes changé | **erreur** (structure changée) |
| Lignes en défaut (illisibles, mal formées, type incompatible, texte trop long, décimales en trop, vide dans une colonne NOT NULL) | lignes **écartées**, le reste est chargé, **avertissement** (`CHARGE_AVEC_AVERTISSEMENT`, nombre de lignes et raison dans le `MESSAGE`) ; erreur si aucune ligne valide ou si plus de 5 % des lignes sont écartées (`seuil_lignes_rejetees`, réglable) |
| Table cible absente | créée à partir du fichier (colonnes VARCHAR ou types déduits) |
| Table cible existante | son format est gardé et contrôlé |
| Fichier vide | erreur (réglable) |
| Erreur sur un fichier | table finale **inchangée** ; les autres fichiers de la même table sont annulés |
| Échec pendant l'écriture | transaction annulée, table finale inchangée |
| Fichier déjà chargé en mode APPEND | ignoré (`DEJA_CHARGE`), sauf `P_FORCER` |

Le tableau complet des contrôles et des codes d'anomalie est dans [`docs/MECANISME.md`](docs/MECANISME.md).

## Contenu

| Fichier | Rôle |
| --- | --- |
| [`docs/MECANISME.md`](docs/MECANISME.md) | Architecture, déroulé, contrôles, statuts, codes d'anomalie, droits, points à valider |
| [`livrable/`](livrable/) | Le livrable à remettre : `ED_UPLOADS_SCRIPT_COMPLET.sql` (`sql/01` à `sql/04` dans un seul fichier, un Run All installe tout, `sql/05` en commentaire ; à regénérer si 01 à 04 changent), `GUIDE_RAPIDE.md` (installer, ajouter un fichier, lancer, lire les logs), `ARCHITECTURE.md` (schéma du flux et des objets) |
| [`sql/01_tables.sql`](sql/01_tables.sql) | 3 tables : `META_CHARGEMENT_FICHIER` (règles), `LOG_CHARGEMENT_FICHIER`, `LOG_CHARGEMENT_ERREUR` ; la vue `V_CHARGEMENT_EXECUTION` (synthèse par appel) ; fonctions utilitaires (aucun stage créé) |
| [`sql/02_procedure_sp_chgt_convertir_xlsx_en_csv.sql`](sql/02_procedure_sp_chgt_convertir_xlsx_en_csv.sql) | `SP_CHGT_CONVERTIR_XLSX_EN_CSV` (Python, openpyxl) |
| [`sql/03_procedure_sp_chgt_preparer_fichier.sql`](sql/03_procedure_sp_chgt_preparer_fichier.sql) | `SP_CHGT_PREPARER_FICHIER` : lecture, contrôles, chargement en table temporaire |
| [`sql/04_procedure_sp_charger_fichiers.sql`](sql/04_procedure_sp_charger_fichiers.sql) | `SP_CHARGER_FICHIERS` : point d'entrée appelé par Airflow |
| [`sql/05_exemple_utilisation.sql`](sql/05_exemple_utilisation.sql) | Exemples de règles, d'appels et de requêtes de suivi |
| [`sql/00_reprise_depuis_bspoc.sql`](sql/00_reprise_depuis_bspoc.sql) | Reprise des règles et de l'historique depuis l'ancien emplacement `BSPOC` (V2 ou V3), sans rien y supprimer, à lancer avant `sql/01` |
| [`sql/06_migration_v1.sql`](sql/06_migration_v1.sql) | Reprise des règles et de l'historique de la version 1 |
| [`sql/07_regles_fichiers_edlm.sql`](sql/07_regles_fichiers_edlm.sql) | Règles des fichiers sources EDLM (55 tables ED_UPLOADS, rapprochement du 24/12/2026) ; points à valider dans [`docs/REGLES_EDLM_A_VALIDER.md`](docs/REGLES_EDLM_A_VALIDER.md) |
| [`sql/08_procedure_sp_charger_nouveaux_fichiers.sql`](sql/08_procedure_sp_charger_nouveaux_fichiers.sql) | `SP_CHARGER_NOUVEAUX_FICHIERS` : appelée par le DAG Airflow ; détecte les fichiers déposés à la racine du stage, appelle `SP_CHARGER_FICHIERS`, archive les fichiers chargés dans `archives/AAAAMMJJ/<id_execution>/`, laisse les fichiers en erreur à la racine (repris au passage suivant) |
| [`airflow/`](airflow) | DAG EDLM C3 à un seul `CALL` (toutes les 15 minutes) et sa variable ; guide dans [`airflow/README.md`](airflow/README.md) |
| [`tests/`](tests) | Jeu de test prêt à lancer : 26 fichiers d'exemple (25 cas), le script attendu / obtenu, et [`tests/CAS_DE_TEST.md`](tests/CAS_DE_TEST.md) (résultat attendu de chaque cas, comment lancer) |
| [`CHANGELOG.md`](CHANGELOG.md) | Changements par rapport à la version 1 |

## Appel

```sql
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(
    ARRAY_CONSTRUCT('@BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT/clients_20261216.csv',
                    '@BD_LEGACY_SDD_C3.BSPOC.STG_FINANCE/budget/budget_2026_12.xlsx'),
    NULL,    -- P_STAGE        : stage par défaut des chemins relatifs (facultatif)
    FALSE,   -- P_DRY_RUN      : TRUE = simulation, aucun chargement
    TRUE,    -- P_ERREUR_SI_KO : exception si un fichier est en erreur (échec de la tâche Airflow)
    FALSE);  -- P_FORCER       : TRUE = recharge un fichier déjà chargé en mode APPEND
```

Même nom et mêmes quatre premiers paramètres qu'en version 1 : l'appel Airflow existant reste valable.

## Chargement automatique (Airflow)

Le DAG `DAG_SNO_LEGACY_EDLM_ED_UPLOADS_CHARGEMENT_FICHIERS_BIE_15min_c3` ne fait qu'un appel, toutes les 15 minutes :

```sql
CALL ED_UPLOADS.SP_CHARGER_NOUVEAUX_FICHIERS('BD_LEGACY_SDD_C3.ED_UPLOADS.<STAGE>', FALSE, TRUE, FALSE);
--                                            P_STAGE                              P_DRY_RUN, P_ERREUR_SI_KO, P_FORCER
```

- Les fichiers arrivent à la **racine** du stage ; un fichier chargé avec succès part dans `archives/AAAAMMJJ/<id_execution>/` ; un fichier en erreur **reste** à la racine et il est retraité au passage suivant.
- Un fichier déjà chargé n'est pas rechargé, sauf s'il a été redéposé depuis (même nom, nouvelle version) ou si `P_FORCER = TRUE` (charge tous les fichiers présents, même déjà chargés).
- Détail : [`docs/MECANISME.md`](docs/MECANISME.md#12-détection-automatique--sp_charger_nouveaux_fichiers-appelée-par-le-dag-airflow) ; DAG : [`airflow/README.md`](airflow/README.md).

## Déclarer un fichier

Une ligne dans `META_CHARGEMENT_FICHIER` ; trois valeurs suffisent pour le cas courant (CSV `;`, en-tête en ligne 1, table remplacée) :

```sql
INSERT INTO ED_UPLOADS.META_CHARGEMENT_FICHIER (NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE)
VALUES ('BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT', 'clients_[0-9]{8}[.]csv', 'ED_UPLOADS.CLIENT');
```

Au besoin : `SEPARATEUR`, `LIGNE_ENTETE` (`0` = pas d'en-tête), `MODE_CHARGEMENT` (`APPEND`), `FEUILLE_XLSX`, et pour les cas rares `OPTIONS` en JSON (encodage, format de date, séparateur décimal...). Liste complète dans [`docs/MECANISME.md`](docs/MECANISME.md#3-table-de-règles-meta_chargement_fichier).

## Mise en place

1. Exécuter dans l'ordre `sql/01` à `sql/04`, ou en une fois `livrable/ED_UPLOADS_SCRIPT_COMPLET.sql` (même contenu ; les tables existantes et leurs logs ne sont pas écrasés) (le rôle doit pouvoir créer une procédure Python avec le package `openpyxl`). Aucun stage n'est créé : les règles pointent vers tes stages existants. Pour les XLSX, le rôle doit pouvoir écrire sur le stage source (voir la documentation).
2. Version 1 déjà en place : exécuter `sql/06_migration_v1.sql`, puis relire les règles reprises. Version précédente déjà en place dans `BSPOC` : exécuter `sql/00_reprise_depuis_bspoc.sql` **avant** l'étape 1, puis faire appeler `ED_UPLOADS.SP_CHARGER_FICHIERS` par Airflow.
3. Lancer le jeu de test : renseigner ton stage existant dans `SET STAGE_TEST` en haut de `tests/01_deposer_fichiers.sql` et de `tests/02_executer_tests.sql`, puis les exécuter dans cet ordre ; la colonne `RESULTAT` doit valoir `OK` sur tous les cas. Les tests n'utilisent que le sous-dossier `tests_chargement/` du stage.
4. Déclarer les règles réelles (voir `sql/05` et `sql/07`), faire une simulation (`P_DRY_RUN = TRUE`), puis un vrai chargement.
5. Détection et archivage : `sql/08` (déjà dans le script complet), puis `tests/03_tests_detection.sql` (même `SET STAGE_TEST`) : `RESULTAT = OK` sur les 13 passages. Ensuite, déployer le DAG (voir `airflow/README.md`).

Le SQL a été relu et analysé syntaxiquement, mais pas encore exécuté sur Snowflake : voir « Points à valider en test » dans la documentation.
