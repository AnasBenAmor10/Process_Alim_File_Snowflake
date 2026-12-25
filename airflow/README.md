# DAG de chargement des fichiers ED_UPLOADS (EDLM C3)

`dags/edlm_c3/ed_uploads/DAG_SNO_LEGACY_EDLM_ED_UPLOADS_CHARGEMENT_FICHIERS_BIE_15min.py` : une tâche, un `CALL`, aucun SQL dans le DAG.

```
Start >> Chargement_nouveaux_fichiers
CALL BD_LEGACY_SDD_C3.ED_UPLOADS.SP_CHARGER_NOUVEAUX_FICHIERS(<stage>, <simulation>, TRUE, <forcer>)
```

Conventions EDLM C3 reprises : boucle sur `ENVS`, `DagConfig` + `common_dag`, `ExecuteurProcedureSnowflake` d'`edlm_utils`, planification lue dans la variable, `max_active_runs=1`, aucune attente entre DAGs, alerte d'échec par `alertes_emails`.

## À déployer

1. Dans le dépôt EDLM Airflow : copier `dags/edlm_c3/ed_uploads/` (le DAG et `variables.json`).
2. Importer `variables.json` dans les variables Airflow (`var_dag_edlm_ed_uploads_chargement_fichiers`, nouvelle : n'écrase rien).
3. **Renseigner le stage** : clé `stage.c3`, nom complet sans `@` (aujourd'hui `BD_LEGACY_SDD_C3.ED_UPLOADS.TODO_NOM_DU_STAGE`). Le même stage que les `NOM_STAGE` des règles de `META_CHARGEMENT_FICHIER`.
4. Snowflake : `sql/08` déployé (inclus dans `livrable/ED_UPLOADS_SCRIPT_COMPLET.sql`), et droits du rôle Airflow sur le stage pour `LIST`, `COPY FILES` et `REMOVE` (voir `docs/MECANISME.md`, section 12.6).

## Variable

| Clé | Valeur livrée | Rôle |
| --- | --- | --- |
| `schedule` | `*/15 * * * *` | Toutes les 15 minutes, heure de Paris (à confirmer) |
| `schema` | `ED_UPLOADS` | Schéma de la procédure ; la base vient de `edlm_config.db.c3` (`bd_legacy_sdd_c3`), base courante de la session |
| `stage` | `{"c3": "BD_LEGACY_SDD_C3.ED_UPLOADS.TODO_NOM_DU_STAGE"}` | Stage lu par la procédure (ou `stage/dossier`) |
| `dry_run` | `false` | `dry_run.tasks.Chargement_nouveaux_fichiers = true` : Airflow n'appelle pas Snowflake (test du DAG seul) |
| `default_args` | `retries 0`, `execution_timeout 1800` | Pas de reprise automatique : le passage suivant reprend les fichiers en erreur |
| `alertes_emails` | `[]` | Destinataires de l'alerte d'échec |

## Lancement manuel (Trigger DAG w/ config)

| Paramètre | Défaut | Effet |
| --- | --- | --- |
| `simulation` | `false` | `true` : tous les contrôles, aucune table écrite, aucun fichier déplacé (P_DRY_RUN) |
| `forcer` | `false` | `true` : charge tous les fichiers présents qui ont une règle, même déjà chargés (P_FORCER) |

Un run planifié prend toujours les valeurs par défaut.

## Résultat

- Tâche verte : rien à charger (`AUCUN_FICHIER`) ou tout est chargé et archivé. Le bilan (JSON de la procédure) est dans le XCom `return_value`.
- Tâche rouge : `-20001` = au moins un fichier en erreur, laissé à la racine du stage et repris au prochain passage ; `-20004` = fichiers chargés, mais un déplacement vers `archives/` a échoué. Détail : `V_CHARGEMENT_EXECUTION`, `LOG_CHARGEMENT_FICHIER` (colonnes `STATUT`, `MESSAGE`, `CHEMIN_RANGEMENT`), `LOG_CHARGEMENT_ERREUR`.
- Un fichier en erreur fait échouer chaque passage tant qu'il n'est pas corrigé (règle ou fichier redéposé) ou retiré du stage.

## Choix faits (à confirmer)

- Nom : `..._ED_UPLOADS_CHARGEMENT_FICHIERS_BIE_15min`, dossier `edlm_c3/ed_uploads/`, tags `LEGACY SNO EDLM ED_UPLOADS FICHIERS C3`.
- Pas d'asset de fin (`trigger_upstream_evt=False`) : un événement toutes les 15 minutes, même sans fichier, lancerait les DAGs aval pour rien. Un DAG dbt qui doit attendre un fichier précis peut utiliser `check_stage_files_sensor` sur `archives/`, ou on ajoutera un asset publié seulement quand un fichier est chargé.
- Les booléens sont passés en texte (`'true'` / `'false'`) par le gabarit Jinja ; Snowflake les convertit en `BOOLEAN` à l'appel (à vérifier au premier passage).

## Vérifié

Import sous Airflow 3.1.8 (`MWAA_ENV_DEPLOYMENT=HPROD`, `edlm_utils` du 23/12) sans erreur ; planification `*/15 * * * *`, `max_active_runs=1`, retries 0 ; appel construit : `CALL bd_legacy_sdd_c3.ED_UPLOADS.SP_CHARGER_NOUVEAUX_FICHIERS(%s, %s, %s, %s)` avec `[stage, 'false', True, 'false']`, et `['…', 'true', True, 'true']` avec `simulation` et `forcer` cochés. Non exécuté contre Snowflake.
