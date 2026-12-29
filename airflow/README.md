# Airflow : chargement et archivage automatiques des fichiers ED_UPLOADS (EDLM C3, DRC)

Tout ce qui sert à Airflow est dans ce dossier. Les scripts du mécanisme (`sql/01` à `sql/07`, `livrable/`) et `SP_CHARGER_FICHIERS` ne changent pas. L'archivage utilise la procédure existante `BD_ADM_OPS_TRV_HPRD.SH_PLATFORM_ARCHIVE_C1.SP_ARCHIVE_LOT`, appelée directement par le DAG ; aucune procédure d'archivage n'est ajoutée.

| Fichier | Rôle |
| --- | --- |
| [`sql/ED_UPLOADS_AIRFLOW.sql`](sql/ED_UPLOADS_AIRFLOW.sql) | `SP_DETECTER_NOUVEAUX_FICHIERS` (le contrôle), `SP_LANCER_CHARGEMENT` (le chargement), `SP_CHGT_LISTER_STAGE` (lecture du stage, interne), `FN_CHGT_REGEX_EXACTE` ; colonnes `TAILLE_FICHIER_DEPOT` et `DT_DEPOT_FICHIER` ajoutées à `LOG_CHARGEMENT_FICHIER` |
| [`dags/edlm_c3/drc/`](dags/edlm_c3/drc/) | Le DAG `DAG_SNO_LEGACY_EDLM_DRC_CHARGEMENT_FICHIERS_BIE_quotidien` et sa variable `var_dag_edlm_drc_chargement_fichiers` |
| [`tests/tests_detection_et_lancement.sql`](tests/tests_detection_et_lancement.sql) | Jeu de test Snowflake de bout en bout, avec le vrai `SP_ARCHIVE_LOT` (21 passages) |
| `tests/test_dag_import.py`, `tests/test_dag_execution_simulee.py` | Contrôles du DAG sous Airflow 3.1.x, sans Snowflake |

## 1. Le DAG

```
Start >> Choix_mode >> [Detection_nouveaux_fichiers >> Fichiers_a_traiter, Lancement_direct]
      >> Chargement_fichiers >> Fichiers_a_archiver >> Archivage_fichiers >> Verification_archivage
```

| Tâche | Ce qu'elle fait |
| --- | --- |
| `Choix_mode` | Champ `fichiers` rempli : `Lancement_direct` (pas de contrôle) ; vide : `Detection_nouveaux_fichiers` |
| `Detection_nouveaux_fichiers` | `CALL SP_DETECTER_NOUVEAUX_FICHIERS(stage, forcer)` |
| `Fichiers_a_traiter` | Rien à charger ni à archiver : le run s'arrête, en succès |
| `Chargement_fichiers` | `CALL SP_LANCER_CHARGEMENT(stage, <JSON du contrôle ou noms>, simulation, TRUE)` ; échoue (`-20001`, alerte) s'il reste un fichier en erreur |
| `Fichiers_a_archiver` | Aucun fichier à archiver : `Archivage_fichiers` est sauté (jamais d'appel avec un motif vide, qui viserait tout le stage) |
| `Archivage_fichiers` | `CALL SP_ARCHIVE_LOT(source, motif, NULL, cible, 'DEPLACE')`, un seul appel, paramètres rendus par le chargement |
| `Verification_archivage` | Échoue (alerte) si `SP_ARCHIVE_LOT` ne rend pas `SUCCESS` (`PARTIAL`, `AUCUN_FICHIER`, `REFUSE`, `ERREUR`) ; le message reprend le statut et l'erreur rendus |

- Chaque jour de 7h15 à 19h45, toutes les 30 minutes (clé `schedule` : `15,45 7-19 * * *`, heure de Paris). `max_active_runs=1`, `catchup=False`, pas d'attente, pas d'asset de fin.
- Run en erreur (un fichier en erreur) : `Chargement_fichiers` échoue, l'archivage n'est pas fait dans ce run ; les fichiers chargés avec succès restent sur le stage et sont archivés au run suivant (le contrôle les voit, le chargement les remet dans les paramètres d'archivage sans les recharger). Ainsi le run en erreur reste en échec et l'alerte part.
- Lancement manuel (Trigger DAG w/ config) : `fichiers` (noms séparés par des virgules, relatifs à la racine du stage ; vide = contrôle automatique), `simulation` (aucune table écrite, rien d'archivé), `forcer` (le contrôle garde tous les fichiers présents qui ont une règle, même déjà chargés ou en erreur).

### Lancer l'archivage seul

`SP_ARCHIVE_LOT` se lance seule à tout moment, sans le DAG :

```sql
CALL BD_ADM_OPS_TRV_HPRD.SH_PLATFORM_ARCHIVE_C1.SP_ARCHIVE_LOT(
    '@BD_LEGACY_SDD_C3.ED_UPLOADS.<STAGE>/',
    '(.*/)?(clients_20261225[.]csv|budget_2026_12[.]xlsx)',
    NULL,
    '@BD_LEGACY_SDD_C3.ED_UPLOADS.<STAGE>/archives/20261228/manuel/',
    'DEPLACE');
```

Le motif et la cible à utiliser pour les fichiers chargés et restés sur le stage sont dans `archivage` du retour de `SP_LANCER_CHARGEMENT` ; un lancement avec une liste vide les donne sans rien charger :

```sql
CALL ED_UPLOADS.SP_LANCER_CHARGEMENT('BD_LEGACY_SDD_C3.ED_UPLOADS.<STAGE>', '', FALSE, FALSE);
```

### Variable `var_dag_edlm_drc_chargement_fichiers`

| Clé | Valeur livrée | Rôle |
| --- | --- | --- |
| `schedule` | `15,45 7-19 * * *` | 7h15, 7h45, …, 19h45 (heure de Paris) : 26 runs par jour |
| `schema` | `ED_UPLOADS` | Schéma des procédures ; la base vient de `edlm_config.db.c3` |
| `stage` | `{"c3": "BD_LEGACY_SDD_C3.ED_UPLOADS.TODO_NOM_DU_STAGE"}` | **À renseigner** : le même stage que les `NOM_STAGE` des règles |
| `procedure_archivage` | `{"c3": "BD_ADM_OPS_TRV_HPRD.SH_PLATFORM_ARCHIVE_C1.SP_ARCHIVE_LOT"}` | Nom complet de `SP_ARCHIVE_LOT` |
| `dry_run.tasks` | `false` | `true` sur une tâche : Airflow n'appelle pas Snowflake pour elle |
| `default_args` | `retries 0`, `execution_timeout 1800` | Le run suivant reprend ce qui doit l'être |
| `alertes_emails` | `[]` | Destinataires de l'alerte d'échec |

## 2. Organisation du stage

| Emplacement | Contenu |
| --- | --- |
| `@STAGE/` (racine) | Fichiers déposés. Un fichier en erreur y reste ; il est repris quand il est redéposé |
| `@STAGE/archives/AAAAMMJJ/<id_execution>/` | Fichiers chargés avec succès, déplacés par `SP_ARCHIVE_LOT` (`reprise_HHMMSS` à la place de l'id quand le run n'a rien chargé) |
| `@STAGE/_conversion_chgt/` | CSV temporaires des XLSX (existant, ignoré) |

## 3. Le contrôle : `SP_DETECTER_NOUVEAUX_FICHIERS(P_STAGE, P_FORCER)`

Liste le stage, ne charge rien, ne déplace rien. Garde les fichiers qui ont une règle active, puis décide d'après le dernier essai réel (hors simulation) de chaque fichier dans `LOG_CHARGEMENT_FICHIER` :

| Situation | Décision |
| --- | --- |
| Jamais essayé, ou redéposé depuis le dernier essai | à charger |
| Dernier essai `ANNULE` | à charger |
| Dernier essai `ERREUR`, `NON_RECONNU`, `AMBIGU`, même fichier | ignoré (pas rechargé à chaque run) |
| Dernier essai `CHARGE` ou `CHARGE_AVEC_AVERTISSEMENT`, même fichier, encore sur le stage | à archiver (compté dans `nb_fichiers_a_archiver`) |

« Même fichier » : même nom, même taille et même date de dépôt (`LIST`) que lors du dernier essai (`TAILLE_FICHIER_DEPOT`, `DT_DEPOT_FICHIER`, notées par le chargement). `P_FORCER = TRUE` : tous les fichiers présents qui ont une règle sont à charger. Un fichier `NON_RECONNU` ou `AMBIGU` dont la règle a été corrigée sans redépôt : lancement manuel ou `forcer`.

Suffixe de copie : un nom comme `EXPORT_CONCENTRATEUR_PRIORITE_202611 1.xlsx` ou `... (1).xlsx` trouve sa règle sans changer le motif. Si le nom ne correspond à aucun `PATTERN_FICHIER`, la règle est cherchée aussi avec le nom sans ce suffixe (espace et chiffres, ou chiffres entre parenthèses, juste avant l'extension), dans le contrôle comme dans `SP_CHARGER_FICHIERS` (fonction `FN_CHGT_NOM_SANS_COPIE`, `sql/04`). Le fichier est chargé sous son vrai nom. Comme son nom contient un espace, `SP_ARCHIVE_LOT` le refuserait : il n'est pas archivé et reste sur le stage, noté chargé, sans être rechargé ni faire échouer `Verification_archivage`.

Retour (texte JSON) : `stage`, `fichiers`, `nb_fichiers_stage`, `nb_fichiers_a_charger`, `nb_fichiers_a_archiver`, `nb_fichiers_en_erreur_inchanges`, `fichiers_en_erreur_inchanges`, `nb_fichiers_sans_regle`, `fichiers_sans_regle`.

## 4. Le chargement : `SP_LANCER_CHARGEMENT(P_STAGE, P_FICHIERS, P_DRY_RUN, P_ERREUR_SI_KO)`

- `P_FICHIERS` : le JSON du contrôle, ou des noms séparés par des virgules (relatifs à la racine du stage ou `@BD.SCHEMA.STAGE/...`) : chargés même s'ils l'ont déjà été ; vide : `AUCUN_FICHIER`.
- Relève la taille et la date de dépôt des fichiers, appelle `SP_CHARGER_FICHIERS` (inchangée, `P_FORCER = TRUE`), note taille et date dans le log.
- Rend dans `archivage` les paramètres de `SP_ARCHIVE_LOT` pour **tous** les fichiers chargés avec succès encore sur le stage (ceux de ce run et ceux restés d'un run précédent) : `source` (`@STAGE/<dossier>/`), `motif` (`(.*/)?(nom1|nom2|...)`, noms exacts, caractères spéciaux entre crochets), `cible` (`@STAGE/<dossier>/archives/AAAAMMJJ/<id_execution>/`), `nb_fichiers`, `fichiers`. `archivage` est `NULL` s'il n'y a rien à archiver, en simulation, ou au-delà de 1000 fichiers (limite de `SP_ARCHIVE_LOT`).
- Ne sont jamais dans `archivage` : un fichier en erreur ou annulé, un fichier redéposé, un fichier d'un sous-dossier (`SP_ARCHIVE_LOT` ne prend que les fichiers directs du dossier source), un nom avec un caractère refusé par `SP_ARCHIVE_LOT` (espace, parenthèse, accent… : sinon tout le lot serait refusé). Ces derniers restent sur le stage.
- Statut : `AUCUN_FICHIER`, `SUCCES`, `SUCCES_AVEC_AVERTISSEMENTS`, `PARTIEL`, `ECHEC`, `SIMULATION_OK`, `SIMULATION_KO`. `P_ERREUR_SI_KO = TRUE` : exception `-20001` sur `PARTIEL` ou `ECHEC`. Autres : `-20003` `P_STAGE` mal formé, `-20005` stage introuvable, `-20006` fichier d'un autre stage.

## 5. Archivage en échec

- `SP_ARCHIVE_LOT` ne lève jamais d'erreur : c'est `Verification_archivage` qui fait échouer le run (et part l'alerte) quand le statut n'est pas `SUCCESS`.
- Le fichier reste sur le stage (en mode `DEPLACE`, rien n'est supprimé au moindre écart) et il est repris au run suivant, sans être rechargé.
- Le détail est dans `T_ARCHIVE_LOG` et dans le XCom de `Archivage_fichiers` ; le chemin d'archive n'est pas noté dans `LOG_CHARGEMENT_FICHIER`.

## 6. Mise en place

1. Snowflake : `sql/01` à `sql/04` (ou `livrable/ED_UPLOADS_SCRIPT_COMPLET.sql`) en place, `sql/04` relancé depuis le 29/12 (fonction `FN_CHGT_NOM_SANS_COPIE`), puis `airflow/sql/ED_UPLOADS_AIRFLOW.sql`.
2. Droits du rôle Airflow : `READ` et `WRITE` sur le stage, `SHOW STAGES` sur son schéma, `USAGE` sur `SP_ARCHIVE_LOT`, `INSERT` sur `T_ARCHIVE_LOG`.
3. Test : `airflow/tests/tests_detection_et_lancement.sql` avec ton stage dans `SET STAGE_TEST` ; `RESULTAT = OK` sur les 23 lignes.
4. Airflow : le DAG dans `dags/edlm_c3/drc/`, la clé `var_dag_edlm_drc_chargement_fichiers` ajoutée au `variables.json` de `drc`, `stage.c3` renseigné. Supprimer `DAG_SNO_LEGACY_EDLM_ED_UPLOADS_CHARGEMENT_FICHIERS_BIE_2h` et `var_dag_edlm_ed_uploads_chargement_fichiers` s'ils ont été déployés.

## 7. Jeu de test Snowflake

Chaque passage fait comme le DAG : contrôle (rien à traiter = `RIEN_A_TRAITER`), chargement (`P_ERREUR_SI_KO = TRUE`), puis `SP_ARCHIVE_LOT` avec les paramètres rendus.

| Passage | Situation | Attendu |
| --- | --- | --- |
| T01 | Simulation : 2 nouveaux fichiers ; sans règle, `archives/`, `_conversion_chgt/` ignorés | `SIMULATION_OK`, rien d'archivé |
| T02 | Les 2 fichiers chargés puis archivés | `SUCCES`, archivage `SUCCESS` |
| T03 | Rien de nouveau | `RIEN_A_TRAITER` |
| T04 | Fichier en erreur | exception `-20001` |
| T05 | Même fichier, pas redéposé | `RIEN_A_TRAITER` |
| T06 | Nouveau fichier de la même table : chargé seul | `SUCCES`, archivé |
| T07 | Fichier en erreur redéposé corrigé | `SUCCES`, archivé |
| T08 | Deux fichiers d'une table, un en erreur | exception `-20001` |
| T09 | Le fichier annulé repris seul | `SUCCES`, archivé |
| T10 | `forcer` : fichier en erreur non redéposé rechargé | exception `-20001` |
| T11 | Run en erreur : un fichier d'une autre table chargé OK reste sur le stage | exception `-20001` |
| T12 | Run suivant : ce fichier est archivé sans être rechargé | `AUCUN_FICHIER`, archivage `SUCCESS` |
| T13 | Même nom redéposé en `APPEND` | `SUCCES`, archivé |
| T14 | Nom avec espace et parenthèses : chargé, pas archivé | `SUCCES` |
| T15 | Ce fichier n'est plus proposé | `RIEN_A_TRAITER` |
| T16 | Archivage en échec simulé | `SUCCES`, archivage `PARTIAL` |
| T17 | Run suivant : archivage repris | `AUCUN_FICHIER`, archivage `SUCCESS` |
| T18 | `P_STAGE` mal formé | exception `-20003` |
| T19 | Lancement manuel d'un fichier | `SUCCES`, archivé |
| T20 | Fichier d'un autre stage | exception `-20006` |
| T21 | Liste vide | `AUCUN_FICHIER` |
| T22 | Suffixe ` 1` et ` (1)` avec un motif strict : chargés, pas archivés | `SUCCES` |
| T23 | Ces fichiers ne sont plus proposés | `RIEN_A_TRAITER` |

## 8. Vérifié, et à vérifier

- DAG importé sous Airflow 3.1.8 et exécuté avec `dag.test()`, procédures simulées, 8 scénarios : run planifié, rien à traiter, manuel, archivage seul (rien à charger), rien à archiver (archivage sauté), archivage `PARTIAL` (vérification en échec, run en échec), fichier en erreur (run en échec, archivage non fait), contrôle en échec.
- Pas encore exécuté sur Snowflake : xlsx dont le nom contient un espace (conversion), `SHOW STAGES` et `LIST` lus par `RESULT_SCAN`, format de `last_modified`, motif `(.*/)?(...)` dans le `LIST ... PATTERN` de `SP_ARCHIVE_LOT`, booléens passés en texte par le DAG.
- Heure de Paris : en été, 7h15 à Paris = 6h15 à Tunis.
