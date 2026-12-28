# Airflow : détection, chargement et archivage automatiques des fichiers ED_UPLOADS (EDLM C3, DRC)

Tout ce qui sert à Airflow est dans ce dossier. Les scripts du mécanisme (`sql/01` à `sql/07`, `livrable/`) et `SP_CHARGER_FICHIERS` ne changent pas. L'archivage utilise la procédure existante `BD_ADM_OPS_TRV_HPRD.SH_PLATFORM_ARCHIVE_C1.SP_ARCHIVE_LOT`, non modifiée.

| Fichier | Rôle |
| --- | --- |
| [`sql/ED_UPLOADS_AIRFLOW.sql`](sql/ED_UPLOADS_AIRFLOW.sql) | Les deux procédures appelées par le DAG : `SP_DETECTER_NOUVEAUX_FICHIERS` (le contrôle) et `SP_LANCER_CHARGEMENT` (le chargement, l'archivage par `SP_ARCHIVE_LOT` et le bilan) ; colonnes `CHEMIN_RANGEMENT`, `TAILLE_FICHIER_DEPOT` et `DT_DEPOT_FICHIER` ajoutées à `LOG_CHARGEMENT_FICHIER` |
| [`dags/edlm_c3/drc/`](dags/edlm_c3/drc/) | Le DAG `DAG_SNO_LEGACY_EDLM_DRC_CHARGEMENT_FICHIERS_BIE_quotidien` et sa variable `var_dag_edlm_drc_chargement_fichiers` (`variables.json`) |
| [`tests/tests_detection_et_lancement.sql`](tests/tests_detection_et_lancement.sql) | Jeu de test Snowflake de bout en bout, avec le vrai `SP_ARCHIVE_LOT` (21 passages) |
| `tests/test_dag_import.py`, `tests/test_dag_execution_simulee.py` | Contrôles du DAG sous Airflow 3.1.x, sans Snowflake |

## 1. Organisation du stage

| Emplacement | Contenu |
| --- | --- |
| `@STAGE/` (racine) | Fichiers déposés par la source. Un fichier en erreur y **reste** ; il est repris quand il est redéposé |
| `@STAGE/archives/AAAAMMJJ/<id_execution>/` | Fichiers chargés avec succès, déplacés par `SP_ARCHIVE_LOT` (le sous-dossier daté évite d'écraser un fichier du même nom chargé un autre jour) |
| `@STAGE/_conversion_chgt/` | CSV temporaires des XLSX (existant, ignoré) |

Les `PATTERN_FICHIER` des règles restent relatifs à la racine du stage : `@STAGE/clients_20261225.csv` est reconnu par `clients_[0-9]{8}[.]csv` (dans `sql/07`, `SET DOSSIER_EDLM = ''`). Les sous-dossiers autres que `archives/` sont lus aussi : c'est la règle qui décide. `P_STAGE = 'BD.SCHEMA.STAGE/dossier'` limite le traitement à `dossier/` (archives dans `dossier/archives/`).

## 2. Le contrôle : `SP_DETECTER_NOUVEAUX_FICHIERS(P_STAGE, P_FORCER)`

Liste le stage, ne charge rien et ne déplace rien. Garde les fichiers qui correspondent à au moins une règle active du stage ; les autres ne sont jamais touchés (comptés dans `nb_fichiers_sans_regle`, 20 premiers noms dans `fichiers_sans_regle`). Puis décide d'après le **dernier essai** de chaque fichier dans `LOG_CHARGEMENT_FICHIER` (appels réels, hors simulation) :

| Situation du fichier | Décision |
| --- | --- |
| Jamais essayé | `fichiers` (à charger) |
| Dernier essai `ERREUR`, `NON_RECONNU` ou `AMBIGU`, **même fichier** | ignoré : pas rechargé à chaque run (`nb_fichiers_en_erreur_inchanges`) |
| Dernier essai en erreur, mais redéposé depuis | `fichiers` (repris) |
| Dernier essai `ANNULE` (annulé à cause d'un autre fichier de la même table) | `fichiers` (repris) |
| Dernier essai `CHARGE` ou `CHARGE_AVEC_AVERTISSEMENT`, même fichier : seul l'archivage avait échoué | `a_archiver` (pas rechargé) |
| Déjà chargé, mais redéposé depuis | `fichiers` (nouvelle version, même nom) |
| Déjà chargé, nom non accepté par `SP_ARCHIVE_LOT` (`CHEMIN_RANGEMENT` = `NON ARCHIVE ...`) | ignoré (`nb_fichiers_non_archivables`) |

**Même fichier** = même nom, même taille et même date de dépôt (`size` et `last_modified` de `LIST`) que lors du dernier essai ; ces deux valeurs sont notées par `SP_LANCER_CHARGEMENT` dans `TAILLE_FICHIER_DEPOT` et `DT_DEPOT_FICHIER`. Pour un essai fait avant l'ajout de ces colonnes : date de dépôt antérieure au début de l'essai.

`P_FORCER = TRUE` : tous les fichiers présents qui ont une règle vont dans `fichiers`, sans regarder les logs (y compris un fichier en erreur non redéposé).

Un fichier `NON_RECONNU` ou `AMBIGU` dont la règle a été corrigée sans redépôt : le recharger par un lancement manuel (champ `fichiers`) ou avec `forcer`.

Retour (texte JSON, transmis tel quel par Airflow au chargement) :

```json
{"stage": "BD_LEGACY_SDD_C3.ED_UPLOADS.STG", "dossier": "", "forcer": false, "a_traiter": true,
 "fichiers": ["clients_20261225.csv"], "a_archiver": [],
 "nb_fichiers_stage": 3, "nb_fichiers_a_charger": 1, "nb_fichiers_a_archiver": 0,
 "nb_fichiers_en_erreur_inchanges": 1, "fichiers_en_erreur_inchanges": ["ventes_20261227.csv"],
 "nb_fichiers_non_archivables": 0, "nb_fichiers_sans_regle": 1, "fichiers_sans_regle": ["lisez_moi.txt"]}
```

## 3. Le chargement : `SP_LANCER_CHARGEMENT(P_STAGE, P_FICHIERS, P_DRY_RUN, P_ERREUR_SI_KO, P_PROC_ARCHIVE)`

`P_FICHIERS` :

- le JSON du contrôle (run planifié) ;
- ou des noms séparés par des virgules, relatifs à la racine du stage, `'clients_20261225.csv, budget/budget_2026_12.xlsx'`, ou complets, `'@BD.SCHEMA.STAGE/...'` (lancement manuel) : **pas de contrôle**, les fichiers sont chargés même s'ils l'ont déjà été. Un fichier d'`archives/` peut être rechargé ainsi : il reste alors où il est ;
- vide : rien à faire (`AUCUN_FICHIER`).

`P_PROC_ARCHIVE` : nom complet de `SP_ARCHIVE_LOT` (défaut `BD_ADM_OPS_TRV_HPRD.SH_PLATFORM_ARCHIVE_C1.SP_ARCHIVE_LOT` ; le DAG le prend dans sa variable).

Déroulé, dans la même procédure :

1. taille et date de dépôt des fichiers relevées (`LIST`), puis notées dans `LOG_CHARGEMENT_FICHIER` ;
2. **chargement** par `SP_CHARGER_FICHIERS` (inchangée, toutes ses règles s'appliquent : tout ou rien par table, table finale inchangée en cas d'erreur), appelée avec `P_FORCER = TRUE` puisque le choix des fichiers est déjà fait ;
3. **archivage**, hors simulation : pour chaque fichier `CHARGE` ou `CHARGE_AVEC_AVERTISSEMENT` (et chaque fichier de `a_archiver`), un appel à `SP_ARCHIVE_LOT` :

   ```sql
   CALL <P_PROC_ARCHIVE>('@BD.SCHEMA.STAGE/<dossier du fichier>/',                       -- source
                         '(.*/)?<nom exact>',                                            -- motif : ce fichier seulement
                         NULL,                                                           -- pas de filtre de date
                         '@BD.SCHEMA.STAGE/<base>archives/AAAAMMJJ/<id_execution>/',     -- cible
                         'DEPLACE');
   ```

   Mode `DEPLACE` : copie, vérification que le fichier est dans la cible avec la même taille, et seulement alors suppression de la source (par son nom complet ; un écart = aucune suppression, `PARTIAL`). `SP_ARCHIVE_LOT` ne lève pas d'erreur et journalise dans `T_ARCHIVE_LOG` ; son statut est lu dans son retour. **Un fichier en erreur ou `ANNULE` n'est jamais déplacé.** Le résultat est noté dans `LOG_CHARGEMENT_FICHIER.CHEMIN_RANGEMENT` :

   | Résultat | `CHEMIN_RANGEMENT` | Suite |
   | --- | --- | --- |
   | `SUCCESS` | chemin d'archive du fichier | — |
   | `PARTIAL`, `AUCUN_FICHIER`, `REFUSE`, `ERREUR`, appel en échec | `ECHEC ARCHIVAGE (<statut>) vers <cible> : <message>` | fichier en place ; au run suivant, le contrôle le propose de nouveau à l'archivage, sans le recharger |
   | nom avec un caractère refusé par `SP_ARCHIVE_LOT` (autre que lettres sans accent, chiffres, `_ - . = /`) | `NON ARCHIVE : ...` | fichier en place, plus proposé ; à déplacer à la main, ou à renommer et redéposer. Simple avertissement |

4. **bilan** : avec `P_ERREUR_SI_KO = TRUE` (le DAG), hors simulation, exception `-20001` s'il reste un fichier en erreur, sinon `-20004` si un archivage n'est pas `SUCCESS`. Les fichiers chargés sont archivés **avant** l'exception : tout est déjà fait et journalisé quand la tâche Airflow échoue (alerte).

Statut : `AUCUN_FICHIER`, `SUCCES`, `SUCCES_AVEC_AVERTISSEMENTS` (avertissements de chargement, archivage en échec ou nom non archivable), `PARTIEL`, `ECHEC`, `SIMULATION_OK`, `SIMULATION_KO`. Autres exceptions : `-20003` `P_STAGE` mal formé, `-20005` stage introuvable, `-20006` fichier demandé sur un autre stage, `-20008` `P_PROC_ARCHIVE` mal formé.

```json
{"statut": "SUCCES", "simulation": false, "mode": "DETECTION", "stage": "BD_LEGACY_SDD_C3.ED_UPLOADS.STG", "dossier": "",
 "id_execution": "…", "nb_fichiers_a_charger": 1, "nb_fichiers_charges": 1, "nb_fichiers_en_erreur": 0,
 "nb_fichiers_annules": 0, "nb_fichiers_a_archiver_seulement": 0, "nb_fichiers_a_ranger": 1,
 "nb_fichiers_non_archivables": 0, "nb_archives_ok": 1, "nb_archivages_ko": 0, "archivages_ko": [],
 "nb_avertissements": 0, "nb_lignes_chargees": 120, "fichiers_en_erreur": [],
 "detection": {"…compteurs du contrôle…"}, "chargement": {"…JSON de SP_CHARGER_FICHIERS…"}}
```

Sans Airflow, les mêmes appels à la main :

```sql
CALL ED_UPLOADS.SP_DETECTER_NOUVEAUX_FICHIERS('BD_LEGACY_SDD_C3.ED_UPLOADS.<STAGE>', FALSE);
CALL ED_UPLOADS.SP_LANCER_CHARGEMENT('BD_LEGACY_SDD_C3.ED_UPLOADS.<STAGE>', '<JSON rendu ci-dessus>', FALSE, TRUE,
                                     'BD_ADM_OPS_TRV_HPRD.SH_PLATFORM_ARCHIVE_C1.SP_ARCHIVE_LOT');
CALL ED_UPLOADS.SP_LANCER_CHARGEMENT('BD_LEGACY_SDD_C3.ED_UPLOADS.<STAGE>', 'clients_20261225.csv', FALSE, TRUE);
```

## 4. Le DAG `DAG_SNO_LEGACY_EDLM_DRC_CHARGEMENT_FICHIERS_BIE_quotidien_c3`

```
Start >> Choix_mode >> Detection_nouveaux_fichiers >> Fichiers_a_traiter >> Chargement_fichiers
                    >> Lancement_direct ----------------------------------->
```

| Tâche | Ce qu'elle fait |
| --- | --- |
| `Choix_mode` | Champ `fichiers` rempli : `Lancement_direct` ; vide : `Detection_nouveaux_fichiers` |
| `Detection_nouveaux_fichiers` | `CALL SP_DETECTER_NOUVEAUX_FICHIERS(stage, forcer)` |
| `Fichiers_a_traiter` | Rien à charger ni à archiver : **le run s'arrête, en succès** (`Chargement_fichiers` sauté) |
| `Lancement_direct` | Lancement manuel avec des noms : passe directement au chargement |
| `Chargement_fichiers` | `CALL SP_LANCER_CHARGEMENT(stage, <JSON du contrôle ou noms>, simulation, TRUE, procédure d'archivage)` : chargement, archivage, bilan ; échoue (alerte) s'il reste un fichier en erreur ou un archivage en échec |

Aucun SQL dans le DAG : les deux tâches Snowflake sont des `CALL` (`ExecuteurProcedureSnowflake`). `Choix_mode` et `Fichiers_a_traiter` ne font que choisir le chemin.

Lancement manuel (Trigger DAG w/ config) :

| Paramètre | Défaut | Effet |
| --- | --- | --- |
| `fichiers` | vide | Noms séparés par des virgules, relatifs à la racine du stage ; vide = contrôle automatique |
| `simulation` | `false` | `true` : tous les contrôles, aucune table écrite, aucun fichier déplacé |
| `forcer` | `false` | `true` : le contrôle garde tous les fichiers présents, même déjà chargés ou en erreur non redéposés |

Un run planifié prend toujours les valeurs par défaut. Conventions EDLM C3 reprises : dossier par entité (`drc`), boucle sur `ENVS`, `DagConfig` + `common_dag`, planification lue dans la variable, `max_active_runs=1`, `catchup=False`, aucune attente entre DAGs, pas d'asset de fin (un événement toutes les 30 minutes, même sans fichier, lancerait les DAGs aval pour rien). Tags : `LEGACY`, `SNO`, `EDLM`, `DRC`, `ED_UPLOADS`, `FICHIERS`, env.

### Variable `var_dag_edlm_drc_chargement_fichiers`

| Clé | Valeur livrée | Rôle |
| --- | --- | --- |
| `schedule` | `15,45 7-19 * * *` | Chaque jour à 7h15, 7h45, …, 19h15, 19h45 (heure de Paris) : 26 runs |
| `schema` | `ED_UPLOADS` | Schéma des procédures ; la base vient de `edlm_config.db.c3` (`bd_legacy_sdd_c3`), base courante de la session |
| `stage` | `{"c3": "BD_LEGACY_SDD_C3.ED_UPLOADS.TODO_NOM_DU_STAGE"}` | **À renseigner** : le même stage que les `NOM_STAGE` des règles |
| `procedure_archivage` | `{"c3": "BD_ADM_OPS_TRV_HPRD.SH_PLATFORM_ARCHIVE_C1.SP_ARCHIVE_LOT"}` | Nom complet de `SP_ARCHIVE_LOT` par environnement |
| `dry_run.tasks` | `false` | `true` sur une tâche : Airflow n'appelle pas Snowflake pour elle |
| `default_args` | `retries 0`, `execution_timeout 1800` | Pas de reprise automatique : le run suivant reprend ce qui doit l'être |
| `alertes_emails` | `[]` | Destinataires de l'alerte d'échec |

## 5. Mise en place

1. Snowflake : `sql/01` à `sql/04` (ou `livrable/ED_UPLOADS_SCRIPT_COMPLET.sql`) déjà en place, puis `airflow/sql/ED_UPLOADS_AIRFLOW.sql`.
2. Droits du rôle Airflow (les procédures sont en `EXECUTE AS CALLER`, `SP_ARCHIVE_LOT` est appelée par `SP_LANCER_CHARGEMENT`) : en plus de ceux du mécanisme, `READ` et `WRITE` sur le stage (pour `LIST`, `COPY FILES`, `REMOVE`), `SHOW STAGES` sur son schéma, `USAGE` sur `SP_ARCHIVE_LOT` et `INSERT` sur `BD_ADM_OPS_TRV_HPRD.SH_PLATFORM_ARCHIVE_C1.T_ARCHIVE_LOG`.
3. Test : `airflow/tests/tests_detection_et_lancement.sql`, avec ton stage dans `SET STAGE_TEST` ; `RESULTAT = OK` sur les 21 lignes de la section 5.1.
4. Airflow : copier le DAG de `dags/edlm_c3/drc/` dans `dags/edlm_c3/drc/` du dépôt EDLM, ajouter la clé `var_dag_edlm_drc_chargement_fichiers` de `variables.json` au `variables.json` de `drc`, renseigner `stage.c3`. **Supprimer l'ancien DAG** `DAG_SNO_LEGACY_EDLM_ED_UPLOADS_CHARGEMENT_FICHIERS_BIE_2h` s'il a été déployé (et l'ancienne variable `var_dag_edlm_ed_uploads_chargement_fichiers`).

## 6. Jeu de test Snowflake

Chaque passage fait comme le DAG : contrôle (rien à traiter = `RIEN_A_TRAITER`), puis `SP_LANCER_CHARGEMENT` (chargement, `SP_ARCHIVE_LOT` par fichier, bilan).

| Passage | Situation | Statut attendu |
| --- | --- | --- |
| T01 | Simulation : 2 nouveaux fichiers ; sans règle, `archives/` et `_conversion_chgt/` ignorés | `SIMULATION_OK`, rien de déplacé |
| T02 | Les 2 fichiers chargés et archivés par `SP_ARCHIVE_LOT` | `SUCCES` |
| T03 | Rien de nouveau | `RIEN_A_TRAITER` |
| T04 | Fichier en erreur : reste à la racine | `ECHEC` |
| T05 | Même fichier, pas redéposé : pas rechargé | `RIEN_A_TRAITER` |
| T06 | `P_FORCER` : rechargé quand même, mode Airflow | exception `-20001` |
| T07 | Nouveau fichier de la même table : chargé seul, le fichier en erreur est sauté | `SUCCES` |
| T08 | Fichier en erreur redéposé corrigé : rechargé et archivé | `SUCCES` |
| T09 | `P_FORCER` sur un fichier déjà chargé : rechargé et archivé | `SUCCES` |
| T10 | Deux fichiers d'une table, un en erreur : `ERREUR` et `ANNULE`, les deux restent | `ECHEC` |
| T11 | Le fichier annulé est repris seul, l'erreur non redéposée sautée | `SUCCES` |
| T12 | Même nom redéposé en `APPEND` : rechargé | `SUCCES` |
| T13 | Déjà chargé, archivage à reprendre : archivé sans être rechargé | `SUCCES` |
| T14 | Nom avec espace et parenthèses : chargé, pas archivable, laissé en place | `SUCCES_AVEC_AVERTISSEMENTS` |
| T15 | Ce fichier n'est plus proposé | `RIEN_A_TRAITER` |
| T16 | Archivage en échec (simulé) : fichier laissé en place, mode Airflow | exception `-20004` |
| T17 | Run suivant : archivage refait, sans rechargement | `SUCCES` |
| T18 | `P_STAGE` mal formé | exception `-20003` |
| T19 | Lancement manuel d'un fichier : pas de contrôle, seul ce fichier est chargé et archivé | `SUCCES` |
| T20 | Lancement manuel d'un fichier d'un autre stage | exception `-20006` |
| T21 | Lancement avec une liste vide | `AUCUN_FICHIER` |

Les règles `TEST ...` de `tests/02`, si elles restent actives sur le même stage, feraient charger les fichiers de `tests_chargement/` par le DAG : lancer `DELETE FROM ED_UPLOADS.META_CHARGEMENT_FICHIER WHERE COMMENTAIRE LIKE 'TEST %';` après les tests, ou tester sur un autre stage. Ce jeu de test supprime ses propres règles à la fin.

## 7. Vérifié, et à vérifier

- DAG importé sous Airflow 3.1.8 (`MWAA_ENV_DEPLOYMENT=HPROD`, `edlm_utils` du 23/12) et exécuté avec `dag.test()`, procédures Snowflake remplacées par des simulations, 5 scénarios : run planifié (contrôle puis chargement avec le JSON, run en succès) ; rien à traiter (chargement sauté, run en succès) ; manuel avec noms (contrôle sauté) ; chargement en erreur (run en échec) ; contrôle en échec (chargement non exécuté, run en échec).
- Pas encore exécuté sur Snowflake. À surveiller au premier passage : `SHOW STAGES` et `LIST` lus par `RESULT_SCAN(LAST_QUERY_ID())`, format de `last_modified` (`Wed, 25 Dec 2026 10:00:00 GMT`), `FLATTEN` d'une variable `VARIANT` NULL, motif `(.*/)?nom` dans le `LIST ... PATTERN` de `SP_ARCHIVE_LOT`, `RESULT_SCAN` après le `CALL` de `SP_ARCHIVE_LOT` par `EXECUTE IMMEDIATE`, booléens passés en texte (`'true'`) par le DAG.
- Heure de Paris : en été, 7h15 à Paris = 6h15 à Tunis.
- `LIST` du stage relit aussi `archives/` à chaque run : si les archives deviennent très nombreuses, prévoir une purge ou une cible d'archive sur un autre stage.
