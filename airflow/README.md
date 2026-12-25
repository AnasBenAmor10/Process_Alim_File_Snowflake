# Airflow : détection et chargement automatique des fichiers ED_UPLOADS (EDLM C3)

Tout ce qui sert à Airflow est dans ce dossier. Les scripts du mécanisme (`sql/01` à `sql/07`, `livrable/`) et `SP_CHARGER_FICHIERS` ne changent pas.

| Fichier | Rôle |
| --- | --- |
| [`sql/ED_UPLOADS_AIRFLOW.sql`](sql/ED_UPLOADS_AIRFLOW.sql) | Les deux procédures appelées par le DAG : `SP_DETECTER_NOUVEAUX_FICHIERS` (le contrôle) et `SP_LANCER_CHARGEMENT` (le lancement et l'archivage) ; colonne `CHEMIN_RANGEMENT` ajoutée à `LOG_CHARGEMENT_FICHIER` |
| [`dags/edlm_c3/ed_uploads/`](dags/edlm_c3/ed_uploads/) | Le DAG `DAG_SNO_LEGACY_EDLM_ED_UPLOADS_CHARGEMENT_FICHIERS_BIE_2h` et sa variable (`variables.json`) |
| [`tests/tests_detection_et_lancement.sql`](tests/tests_detection_et_lancement.sql) | Jeu de test Snowflake des deux procédures (16 passages) |
| `tests/test_dag_import.py`, `tests/test_dag_execution_simulee.py` | Contrôles du DAG sous Airflow 3.1.x, sans Snowflake |

## 1. Organisation du stage

| Emplacement | Contenu |
| --- | --- |
| `@STAGE/` (racine) | Fichiers déposés par la source. Un fichier en erreur y **reste** et il est repris au passage suivant |
| `@STAGE/archives/AAAAMMJJ/<id_execution>/` | Fichiers chargés avec succès (le sous-dossier daté évite d'écraser un fichier du même nom chargé un autre jour) |
| `@STAGE/_conversion_chgt/` | CSV temporaires des XLSX (existant, ignoré) |

Les `PATTERN_FICHIER` des règles restent relatifs à la racine du stage : `@STAGE/clients_20261225.csv` est reconnu par `clients_[0-9]{8}[.]csv` (dans `sql/07`, `SET DOSSIER_EDLM = ''`). Les sous-dossiers autres que `archives/` sont lus aussi : c'est la règle qui décide. `P_STAGE = 'BD.SCHEMA.STAGE/dossier'` limite le traitement à `dossier/` (archives dans `dossier/archives/`).

## 2. Le contrôle : `SP_DETECTER_NOUVEAUX_FICHIERS(P_STAGE, P_FORCER)`

Liste le stage, ne charge rien et ne déplace rien. Garde les fichiers qui correspondent à au moins une règle active du stage ; les autres ne sont jamais touchés (comptés dans `nb_fichiers_sans_regle`, 20 premiers noms dans `fichiers_sans_regle`). Puis, d'après `LOG_CHARGEMENT_FICHIER` (appels réels, hors simulation) :

| Situation du fichier | Rendu dans |
| --- | --- |
| Jamais chargé avec succès | `fichiers` |
| Dernier état `ERREUR`, `NON_RECONNU`, `AMBIGU` ou `ANNULE` | `fichiers` (repris) |
| Déjà chargé, mais redéposé depuis (date de dépôt donnée par `LIST` après le début du dernier chargement réussi) | `fichiers` (nouvelle version, même nom) |
| Déjà chargé et pas redéposé : seul le déplacement avait échoué | `a_archiver` (pas rechargé) |

`P_FORCER = TRUE` : tous les fichiers présents qui ont une règle vont dans `fichiers`, sans regarder les logs.

Retour (texte JSON, transmis tel quel par Airflow au lancement) :

```json
{"stage": "BD_LEGACY_SDD_C3.ED_UPLOADS.STG", "dossier": "", "forcer": false,
 "fichiers": ["clients_20261225.csv"], "a_archiver": [],
 "nb_fichiers_stage": 2, "nb_fichiers_a_charger": 1, "nb_fichiers_a_archiver": 0,
 "nb_fichiers_sans_regle": 1, "fichiers_sans_regle": ["lisez_moi.txt"]}
```

## 3. Le lancement : `SP_LANCER_CHARGEMENT(P_STAGE, P_FICHIERS, P_DRY_RUN, P_ERREUR_SI_KO)`

`P_FICHIERS` :

- le JSON du contrôle (run planifié) ;
- ou des noms séparés par des virgules, relatifs à la racine du stage, `'clients_20261225.csv, budget/budget_2026_12.xlsx'`, ou complets, `'@BD.SCHEMA.STAGE/...'` (lancement manuel) : **pas de contrôle**, les fichiers sont chargés même s'ils l'ont déjà été. Un fichier d'`archives/` peut être rechargé ainsi : il reste alors où il est ;
- vide : rien à faire (`AUCUN_FICHIER`).

Déroulé : `SP_CHARGER_FICHIERS` (inchangée, toutes ses règles s'appliquent : tout ou rien par table, table finale inchangée en cas d'erreur), appelée avec `P_FORCER = TRUE` puisque le choix des fichiers est déjà fait ; puis, hors simulation, chaque fichier `CHARGE` ou `CHARGE_AVEC_AVERTISSEMENT` (et chaque fichier de `a_archiver`) est copié dans `archives/AAAAMMJJ/<id_execution>/` (`COPY FILES`) et supprimé de la racine (`REMOVE`). Un fichier en erreur ou `ANNULE` reste en place.

- `LOG_CHARGEMENT_FICHIER.CHEMIN_RANGEMENT` : chemin d'archive, ou `ECHEC DEPLACEMENT ...` avec la raison. Si le déplacement échoue, la table est déjà chargée : au contrôle suivant, le fichier part dans `a_archiver`, sans être rechargé.
- `REMOVE @stage/chemin` supprime tout ce qui commence par ce chemin : la procédure liste d'abord ce chemin ; si un autre fichier commence pareil (`clients.csv` et `clients.csv.old`), la suppression passe par une expression exacte (`FN_CHGT_REGEX_EXACTE`). Elle vérifie qu'un seul fichier a été supprimé.
- Statut : `AUCUN_FICHIER`, `SUCCES`, `SUCCES_AVEC_AVERTISSEMENTS`, `PARTIEL`, `ECHEC`, `SIMULATION_OK`, `SIMULATION_KO`. Avec `P_ERREUR_SI_KO = TRUE`, hors simulation : exception `-20001` si un fichier est en erreur, sinon `-20004` si un déplacement a échoué. `-20003` : `P_STAGE` mal formé ; `-20005` : stage introuvable ; `-20006` : fichier demandé sur un autre stage.

```json
{"statut": "SUCCES", "simulation": false, "mode": "DETECTION", "stage": "BD_LEGACY_SDD_C3.ED_UPLOADS.STG", "dossier": "",
 "id_execution": "…", "nb_fichiers_a_charger": 1, "nb_fichiers_charges": 1, "nb_fichiers_en_erreur": 0,
 "nb_fichiers_annules": 0, "nb_fichiers_a_archiver_seulement": 0, "nb_fichiers_archives": 1, "nb_deplacements_ko": 0,
 "nb_avertissements": 0, "nb_lignes_chargees": 120,
 "detection": {"nb_fichiers_stage": 2, "nb_fichiers_sans_regle": 1, "fichiers_sans_regle": ["lisez_moi.txt"]},
 "chargement": {"…JSON de SP_CHARGER_FICHIERS…"}}
```

Sans Airflow, les mêmes appels à la main :

```sql
CALL ED_UPLOADS.SP_DETECTER_NOUVEAUX_FICHIERS('BD_LEGACY_SDD_C3.ED_UPLOADS.<STAGE>', FALSE);
CALL ED_UPLOADS.SP_LANCER_CHARGEMENT('BD_LEGACY_SDD_C3.ED_UPLOADS.<STAGE>', '<JSON rendu ci-dessus>', FALSE, TRUE);
CALL ED_UPLOADS.SP_LANCER_CHARGEMENT('BD_LEGACY_SDD_C3.ED_UPLOADS.<STAGE>', 'clients_20261225.csv', FALSE, TRUE);
```

## 4. Le DAG

```
Start >> Choix_mode >> Detection_nouveaux_fichiers >> Chargement_fichiers
                    >> Lancement_direct ------------>
```

- **Champ `fichiers` vide** (run planifié, ou manuel sans nom) : `Detection_nouveaux_fichiers` appelle le contrôle, puis `Chargement_fichiers` appelle le lancement avec le JSON du contrôle (XCom).
- **Champ `fichiers` rempli** (lancement manuel) : pas de contrôle ; `Chargement_fichiers` appelle le lancement avec ces noms.
- Aucun SQL dans le DAG : chaque tâche Snowflake est un `CALL` (`ExecuteurProcedureSnowflake`). `Choix_mode` ne fait que choisir la branche.
- `Chargement_fichiers` part après la branche choisie (`none_failed_min_one_success`) ; si le contrôle échoue, rien n'est chargé.

Lancement manuel (Trigger DAG w/ config) :

| Paramètre | Défaut | Effet |
| --- | --- | --- |
| `fichiers` | vide | Noms séparés par des virgules, relatifs à la racine du stage ; vide = contrôle automatique |
| `simulation` | `false` | `true` : tous les contrôles, aucune table écrite, aucun fichier déplacé |
| `forcer` | `false` | `true` : le contrôle garde tous les fichiers présents, même déjà chargés |

Un run planifié prend toujours les valeurs par défaut. Conventions EDLM C3 reprises : boucle sur `ENVS`, `DagConfig` + `common_dag`, planification lue dans la variable, `max_active_runs=1`, aucune attente entre DAGs, pas d'asset de fin (un événement toutes les 2 heures, même sans fichier, lancerait les DAGs aval pour rien).

### Variable `var_dag_edlm_ed_uploads_chargement_fichiers`

| Clé | Valeur livrée | Rôle |
| --- | --- | --- |
| `schedule` | `0 */2 * * *` | Toutes les 2 heures, aux heures paires (0h, 2h, 4h...), heure de Paris |
| `schema` | `ED_UPLOADS` | Schéma des procédures ; la base vient de `edlm_config.db.c3` (`bd_legacy_sdd_c3`), base courante de la session |
| `stage` | `{"c3": "BD_LEGACY_SDD_C3.ED_UPLOADS.TODO_NOM_DU_STAGE"}` | **À renseigner** : le même stage que les `NOM_STAGE` des règles |
| `dry_run.tasks` | `false` | `true` sur une tâche : Airflow n'appelle pas Snowflake pour elle |
| `default_args` | `retries 0`, `execution_timeout 1800` | Pas de reprise automatique : le passage suivant reprend les fichiers en erreur |
| `alertes_emails` | `[]` | Destinataires de l'alerte d'échec |

## 5. Mise en place

1. Snowflake : `sql/01` à `sql/04` (ou `livrable/ED_UPLOADS_SCRIPT_COMPLET.sql`) déjà en place, puis `airflow/sql/ED_UPLOADS_AIRFLOW.sql`.
2. Droits du rôle Airflow en plus de ceux du mécanisme : `READ` et `WRITE` sur le stage interne (ou `USAGE` sur un stage externe autorisé en écriture) pour `LIST`, `COPY FILES` et `REMOVE`, et la possibilité de faire `SHOW STAGES` sur son schéma.
3. Test : `airflow/tests/tests_detection_et_lancement.sql`, avec ton stage dans `SET STAGE_TEST` ; `RESULTAT = OK` sur les 16 lignes de la section 5.1.
4. Airflow : copier `dags/edlm_c3/ed_uploads/` dans le dépôt EDLM, importer `variables.json` (nouvelle variable, n'écrase rien), renseigner `stage.c3`.

## 6. Jeu de test Snowflake

| Passage | Situation | Statut attendu |
| --- | --- | --- |
| T01 | Contrôle + simulation : 2 nouveaux fichiers ; sans règle, `archives/` et `_conversion_chgt/` ignorés | `SIMULATION_OK`, rien de déplacé |
| T02 | Contrôle + lancement : les 2 fichiers chargés et archivés | `SUCCES` |
| T03 | Rien de nouveau | `AUCUN_FICHIER` |
| T04 | Fichier en erreur : reste à la racine | `ECHEC` |
| T05 | Dernier état `ERREUR` : repris | `ECHEC` |
| T06 | Même passage, `P_ERREUR_SI_KO = TRUE` | exception `-20001` |
| T07 | Fichier valide de la même table : `ANNULE`, reste à la racine | `ECHEC` |
| T08 | Fichier en erreur retiré : le fichier annulé est chargé et archivé | `SUCCES` |
| T09 | Plus rien à charger | `AUCUN_FICHIER` |
| T10 | Même nom redéposé en `APPEND` : rechargé | `SUCCES` |
| T11 | Déjà chargé, déplacement à reprendre : archivé sans être rechargé | `SUCCES` |
| T12 | Même situation, contrôle avec `P_FORCER = TRUE` : rechargé puis archivé | `SUCCES` |
| T13 | `P_STAGE` mal formé | exception `-20003` |
| T14 | Lancement manuel d'un fichier : pas de contrôle, seul ce fichier est chargé et archivé | `SUCCES` |
| T15 | Lancement manuel d'un fichier d'un autre stage | exception `-20006` |
| T16 | Lancement avec une liste vide | `AUCUN_FICHIER` |

Les règles `TEST ...` de `tests/02`, si elles restent actives sur le même stage, feraient charger les fichiers de `tests_chargement/` par le DAG : lancer `DELETE FROM ED_UPLOADS.META_CHARGEMENT_FICHIER WHERE COMMENTAIRE LIKE 'TEST %';` après les tests, ou tester sur un autre stage. Ce jeu de test supprime ses propres règles à la fin.

## 7. Vérifié, et à vérifier

- DAG importé sous Airflow 3.1.8 (`MWAA_ENV_DEPLOYMENT=HPROD`, `edlm_utils` du 23/12) et exécuté avec `dag.test()`, procédures Snowflake remplacées par des simulations : run planifié = contrôle puis lancement avec le JSON ; manuel avec noms = contrôle sauté, lancement avec les noms ; `forcer` transmis au contrôle ; contrôle en échec = lancement non exécuté.
- Pas encore exécuté sur Snowflake. À surveiller au premier passage : `SHOW STAGES` et `LIST` lus par `RESULT_SCAN(LAST_QUERY_ID())`, format de `last_modified` (`Wed, 25 Dec 2026 10:00:00 GMT`), `FLATTEN` d'une variable `VARIANT` NULL, `COPY FILES` d'un dossier à l'autre du même stage, `REMOVE '@stage/chemin'` et `REMOVE ... PATTERN`, booléens passés en texte (`'true'`) par le DAG.
- Ne pas redéposer un fichier pendant un passage : une version déposée entre le contrôle et le `REMOVE` serait archivée sans être chargée.
