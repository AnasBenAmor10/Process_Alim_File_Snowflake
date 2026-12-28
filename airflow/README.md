# Airflow : détection, chargement et archivage automatiques des fichiers ED_UPLOADS (EDLM C3)

Tout ce qui sert à Airflow est dans ce dossier. Les scripts du mécanisme (`sql/01` à `sql/07`, `livrable/`) et `SP_CHARGER_FICHIERS` ne changent pas. L'archivage utilise la procédure existante `BD_ADM_OPS_TRV_HPRD.SH_PLATFORM_ARCHIVE_C1.SP_ARCHIVE_LOT`, non modifiée.

| Fichier | Rôle |
| --- | --- |
| [`sql/ED_UPLOADS_AIRFLOW.sql`](sql/ED_UPLOADS_AIRFLOW.sql) | Les procédures appelées par le DAG : `SP_DETECTER_NOUVEAUX_FICHIERS` (le contrôle), `SP_LANCER_CHARGEMENT` (le chargement et le plan d'archivage), `SP_BILAN_TRAITEMENT` (le bilan) ; colonnes `CHEMIN_RANGEMENT`, `TAILLE_FICHIER_DEPOT` et `DT_DEPOT_FICHIER` ajoutées à `LOG_CHARGEMENT_FICHIER` |
| [`dags/edlm_c3/ed_uploads/`](dags/edlm_c3/ed_uploads/) | Le DAG `DAG_SNO_LEGACY_EDLM_ED_UPLOADS_CHARGEMENT_FICHIERS_BIE_30min` et sa variable (`variables.json`) |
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

## 3. Le chargement : `SP_LANCER_CHARGEMENT(P_STAGE, P_FICHIERS, P_DRY_RUN, P_ERREUR_SI_KO)`

`P_FICHIERS` :

- le JSON du contrôle (run planifié) ;
- ou des noms séparés par des virgules, relatifs à la racine du stage, `'clients_20261225.csv, budget/budget_2026_12.xlsx'`, ou complets, `'@BD.SCHEMA.STAGE/...'` (lancement manuel) : **pas de contrôle**, les fichiers sont chargés même s'ils l'ont déjà été. Un fichier d'`archives/` peut être rechargé ainsi : il reste alors où il est ;
- vide : rien à faire (`AUCUN_FICHIER`).

Déroulé :

1. taille et date de dépôt des fichiers relevées (`LIST`), puis notées dans `LOG_CHARGEMENT_FICHIER` ;
2. `SP_CHARGER_FICHIERS` (inchangée, toutes ses règles s'appliquent : tout ou rien par table, table finale inchangée en cas d'erreur), appelée avec `P_FORCER = TRUE` puisque le choix des fichiers est déjà fait ;
3. hors simulation, **plan d'archivage** (`archivage` du retour) : pour chaque fichier `CHARGE` ou `CHARGE_AVEC_AVERTISSEMENT` (et chaque fichier de `a_archiver`), les paramètres de son appel à `SP_ARCHIVE_LOT`. Un fichier en erreur ou `ANNULE` n'y est jamais. **Cette procédure ne déplace aucun fichier.**

| Élément du plan | Valeur | Paramètre de `SP_ARCHIVE_LOT` |
| --- | --- | --- |
| `source` | `@BD.SCHEMA.STAGE/<dossier du fichier>/` | `P_STAGE_SRC` |
| `motif` | `(.*/)?<nom exact>`, caractères spéciaux entre crochets (`clients_20261225[.]csv`) : ne sélectionne que ce fichier | `P_PATTERN` |
| — | `NULL` (pas de filtre de date) | `P_DATE` |
| `cible` | `@BD.SCHEMA.STAGE/<base>archives/AAAAMMJJ/<id_execution>/<sous-dossier>/` | `P_TARGET` |
| — | `'DEPLACE'` | `P_MODE` |
| `archivable` | `FALSE` si le chemin a un caractère refusé par `SP_ARCHIVE_LOT` (autre que lettres sans accent, chiffres, `_ - . = /`) : le fichier reste en place | — |

Statut : `AUCUN_FICHIER`, `SUCCES`, `SUCCES_AVEC_AVERTISSEMENTS`, `PARTIEL`, `ECHEC`, `SIMULATION_OK`, `SIMULATION_KO`. Avec `P_ERREUR_SI_KO = TRUE`, hors simulation : exception `-20001` si un fichier est en erreur. Le DAG passe `FALSE` : les fichiers chargés sont d'abord archivés, l'échec est levé par le bilan. `-20003` : `P_STAGE` mal formé ; `-20005` : stage introuvable ; `-20006` : fichier demandé sur un autre stage.

```json
{"statut": "SUCCES", "simulation": false, "mode": "DETECTION", "stage": "BD_LEGACY_SDD_C3.ED_UPLOADS.STG", "dossier": "",
 "id_execution": "…", "nb_fichiers_a_charger": 1, "nb_fichiers_charges": 1, "nb_fichiers_en_erreur": 0,
 "nb_fichiers_annules": 0, "nb_fichiers_a_archiver_seulement": 0, "nb_fichiers_a_ranger": 1,
 "nb_fichiers_non_archivables": 0, "nb_avertissements": 0, "nb_lignes_chargees": 120, "fichiers_en_erreur": [],
 "archivage": [{"fichier": "clients_20261225.csv", "id_execution": "…", "archivable": true,
                "source": "@BD_LEGACY_SDD_C3.ED_UPLOADS.STG/", "motif": "(.*/)?clients_20261225[.]csv",
                "cible": "@BD_LEGACY_SDD_C3.ED_UPLOADS.STG/archives/20261228/…/"}],
 "detection": {"…compteurs du contrôle…"}, "chargement": {"…JSON de SP_CHARGER_FICHIERS…"}}
```

## 4. L'archivage : `SP_ARCHIVE_LOT` (existante), un appel par fichier

Mode `DEPLACE` : copie (`COPY FILES`), vérification que le fichier est dans la cible avec la même taille, et seulement alors suppression de la source, par son nom complet. Un écart : aucune suppression (`PARTIAL`). Elle ne lève jamais d'erreur ; elle rend `{"statut": "SUCCESS" | "PARTIAL" | "AUCUN_FICHIER" | "REFUSE" | "ERREUR", ...}` et journalise dans `T_ARCHIVE_LOG`. Le statut est lu par le bilan.

## 5. Le bilan : `SP_BILAN_TRAITEMENT(P_STAGE, P_CHARGEMENT, P_ARCHIVAGES, P_ERREUR_SI_KO)`

Reçoit le retour du chargement et, pour chaque fichier archivable, le retour de `SP_ARCHIVE_LOT` (tableau construit par le DAG). Note dans `LOG_CHARGEMENT_FICHIER.CHEMIN_RANGEMENT`, sur la ligne de l'essai qui a chargé le fichier :

| Résultat | `CHEMIN_RANGEMENT` | Suite |
| --- | --- | --- |
| `SUCCESS` | chemin d'archive du fichier | — |
| `PARTIAL`, `AUCUN_FICHIER`, `REFUSE`, `ERREUR`, appel en échec | `ECHEC ARCHIVAGE (<statut>) vers <cible> : <message>` | fichier en place ; au run suivant, le contrôle le propose de nouveau à l'archivage, sans le recharger |
| chemin non archivable | `NON ARCHIVE : ...` | fichier en place, plus proposé ; à déplacer à la main, ou à renommer et redéposer. Simple avertissement |

Puis, avec `P_ERREUR_SI_KO = TRUE` (le DAG), hors simulation : exception `-20001` s'il reste un fichier en erreur, sinon `-20004` si un archivage n'est pas `SUCCESS`. C'est la tâche qui alerte. `-20007` : pas de résultat de chargement (la tâche de chargement a échoué).

## 6. Le DAG

```
Start >> Choix_mode >> Detection_nouveaux_fichiers >> Fichiers_a_traiter >> Chargement_fichiers
                    >> Lancement_direct ----------------------------------->
Chargement_fichiers >> Liste_archivage >> Archivage_fichier (un par fichier) >> Resultats_archivage >> Bilan_traitement
```

| Tâche | Ce qu'elle fait |
| --- | --- |
| `Choix_mode` | Champ `fichiers` rempli : `Lancement_direct` ; vide : `Detection_nouveaux_fichiers` |
| `Detection_nouveaux_fichiers` | `CALL SP_DETECTER_NOUVEAUX_FICHIERS(stage, forcer)` |
| `Fichiers_a_traiter` | Rien à charger ni à archiver : **le run s'arrête, en succès**, toutes les tâches suivantes sautées |
| `Chargement_fichiers` | `CALL SP_LANCER_CHARGEMENT(stage, <JSON du contrôle ou noms>, simulation, FALSE)` |
| `Liste_archivage` | Paramètres de `SP_ARCHIVE_LOT` des fichiers archivables du plan (aucun : pas d'archivage) |
| `Archivage_fichier` | `CALL SP_ARCHIVE_LOT(source, motif, NULL, cible, 'DEPLACE')`, une tâche par fichier (tâche mappée) |
| `Resultats_archivage` | Rassemble le retour de chaque appel (`null` si un appel a échoué) |
| `Bilan_traitement` | `CALL SP_BILAN_TRAITEMENT(stage, <chargement>, <résultats>, TRUE)` ; part même si une tâche précédente a échoué (`all_done`) |

- Aucun SQL dans le DAG : chaque tâche Snowflake est un `CALL` (`ExecuteurProcedureSnowflake`). Les tâches Python ne font que choisir le chemin et passer les résultats d'une procédure à l'autre.
- `SP_ARCHIVE_LOT` est appelée avec `cfg.archive_snowflake_params()` : base et schéma de la variable commune `archive_config`, connexion du DAG.
- Un fichier en erreur n'est jamais déplacé ; le run échoue (alerte) par le bilan, après l'archivage des fichiers chargés.

Lancement manuel (Trigger DAG w/ config) :

| Paramètre | Défaut | Effet |
| --- | --- | --- |
| `fichiers` | vide | Noms séparés par des virgules, relatifs à la racine du stage ; vide = contrôle automatique |
| `simulation` | `false` | `true` : tous les contrôles, aucune table écrite, aucun fichier déplacé |
| `forcer` | `false` | `true` : le contrôle garde tous les fichiers présents, même déjà chargés ou en erreur non redéposés |

Un run planifié prend toujours les valeurs par défaut. Conventions EDLM C3 reprises : boucle sur `ENVS`, `DagConfig` + `common_dag`, planification lue dans la variable, `max_active_runs=1`, `catchup=False`, aucune attente entre DAGs, pas d'asset de fin (un événement toutes les 30 minutes, même sans fichier, lancerait les DAGs aval pour rien).

### Variable `var_dag_edlm_ed_uploads_chargement_fichiers`

| Clé | Valeur livrée | Rôle |
| --- | --- | --- |
| `schedule` | `15,45 7-19 * * *` | Chaque jour à 7h15, 7h45, …, 19h15, 19h45 (heure de Paris) : 26 runs |
| `schema` | `ED_UPLOADS` | Schéma des procédures ; la base vient de `edlm_config.db.c3` (`bd_legacy_sdd_c3`), base courante de la session |
| `stage` | `{"c3": "BD_LEGACY_SDD_C3.ED_UPLOADS.TODO_NOM_DU_STAGE"}` | **À renseigner** : le même stage que les `NOM_STAGE` des règles |
| `dry_run.tasks` | `false` | `true` sur une tâche : Airflow n'appelle pas Snowflake pour elle |
| `default_args` | `retries 0`, `execution_timeout 1800` | Pas de reprise automatique : le run suivant reprend ce qui doit l'être |
| `alertes_emails` | `[]` | Destinataires de l'alerte d'échec |

Variable commune attendue (existante pour les autres DAGs qui archivent) : `archive_config = {"db": "BD_ADM_OPS_TRV_HPRD", "schema": {"c3": "SH_PLATFORM_ARCHIVE_C1"}}`.

## 7. Mise en place

1. Snowflake : `sql/01` à `sql/04` (ou `livrable/ED_UPLOADS_SCRIPT_COMPLET.sql`) déjà en place, puis `airflow/sql/ED_UPLOADS_AIRFLOW.sql`.
2. Droits du rôle Airflow (les procédures sont en `EXECUTE AS CALLER`) : en plus de ceux du mécanisme, `READ` et `WRITE` sur le stage (pour `LIST`, `COPY FILES`, `REMOVE`), `SHOW STAGES` sur son schéma, `USAGE` sur `SP_ARCHIVE_LOT` et `INSERT` sur `BD_ADM_OPS_TRV_HPRD.SH_PLATFORM_ARCHIVE_C1.T_ARCHIVE_LOG`.
3. Test : `airflow/tests/tests_detection_et_lancement.sql`, avec ton stage dans `SET STAGE_TEST` ; `RESULTAT = OK` sur les 21 lignes de la section 5.1.
4. Airflow : copier `dags/edlm_c3/ed_uploads/` dans le dépôt EDLM, importer `variables.json`, renseigner `stage.c3`, vérifier `archive_config`. **Supprimer l'ancien DAG** `..._BIE_2h` s'il a été déployé (renommé en `..._BIE_30min`).

## 8. Jeu de test Snowflake

Chaque passage fait comme le DAG : contrôle (rien à traiter = `RIEN_A_TRAITER`), chargement, `SP_ARCHIVE_LOT` par fichier, bilan.

| Passage | Situation | Statut attendu |
| --- | --- | --- |
| T01 | Simulation : 2 nouveaux fichiers ; sans règle, `archives/` et `_conversion_chgt/` ignorés | `SIMULATION_OK`, rien de déplacé |
| T02 | Les 2 fichiers chargés et archivés par `SP_ARCHIVE_LOT` | `SUCCES` |
| T03 | Rien de nouveau | `RIEN_A_TRAITER` |
| T04 | Fichier en erreur : reste à la racine | `ECHEC` |
| T05 | Même fichier, pas redéposé : pas rechargé | `RIEN_A_TRAITER` |
| T06 | `P_FORCER` : rechargé quand même, bilan en mode Airflow | exception `-20001` |
| T07 | Nouveau fichier de la même table : chargé seul, le fichier en erreur est sauté | `SUCCES` |
| T08 | Fichier en erreur redéposé corrigé : rechargé et archivé | `SUCCES` |
| T09 | `P_FORCER` sur un fichier déjà chargé : rechargé et archivé | `SUCCES` |
| T10 | Deux fichiers d'une table, un en erreur : `ERREUR` et `ANNULE`, les deux restent | `ECHEC` |
| T11 | Le fichier annulé est repris seul, l'erreur non redéposée sautée | `SUCCES` |
| T12 | Même nom redéposé en `APPEND` : rechargé | `SUCCES` |
| T13 | Déjà chargé, archivage à reprendre : archivé sans être rechargé | `SUCCES` |
| T14 | Nom avec espace et parenthèses : chargé, pas archivable, laissé en place | `SUCCES` (bilan : avertissement) |
| T15 | Ce fichier n'est plus proposé | `RIEN_A_TRAITER` |
| T16 | Archivage en échec (simulé) : fichier laissé en place, bilan en mode Airflow | exception `-20004` |
| T17 | Run suivant : archivage refait, sans rechargement | `SUCCES` |
| T18 | `P_STAGE` mal formé | exception `-20003` |
| T19 | Lancement manuel d'un fichier : pas de contrôle, seul ce fichier est chargé et archivé | `SUCCES` |
| T20 | Lancement manuel d'un fichier d'un autre stage | exception `-20006` |
| T21 | Lancement avec une liste vide | `AUCUN_FICHIER` |

Les règles `TEST ...` de `tests/02`, si elles restent actives sur le même stage, feraient charger les fichiers de `tests_chargement/` par le DAG : lancer `DELETE FROM ED_UPLOADS.META_CHARGEMENT_FICHIER WHERE COMMENTAIRE LIKE 'TEST %';` après les tests, ou tester sur un autre stage. Ce jeu de test supprime ses propres règles à la fin.

## 9. Vérifié, et à vérifier

- DAG importé sous Airflow 3.1.8 (`MWAA_ENV_DEPLOYMENT=HPROD`, `edlm_utils` du 23/12) et exécuté avec `dag.test()`, procédures Snowflake remplacées par des simulations, 6 scénarios : run planifié (contrôle, chargement, 2 archivages, un nom non archivable écarté, bilan, run en succès) ; rien à traiter (run en succès, tout sauté après le contrôle) ; manuel avec noms (contrôle sauté) ; fichier en erreur (bilan en échec, run en échec) ; archivage `PARTIAL` (bilan en échec) ; contrôle en échec (bilan en échec, run en échec).
- Pas encore exécuté sur Snowflake. À surveiller au premier passage : `SHOW STAGES` et `LIST` lus par `RESULT_SCAN(LAST_QUERY_ID())`, format de `last_modified` (`Wed, 25 Dec 2026 10:00:00 GMT`), `FLATTEN` d'une variable `VARIANT` NULL, motif `(.*/)?nom` dans le `LIST ... PATTERN` de `SP_ARCHIVE_LOT`, booléens passés en texte (`'true'`) par le DAG.
- Heure de Paris : en été, 7h15 à Paris = 6h15 à Tunis.
- `LIST` du stage relit aussi `archives/` à chaque run : si les archives deviennent très nombreuses, prévoir une purge ou une cible d'archive sur un autre stage.
