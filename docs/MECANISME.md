# Procédure de chargement de fichiers : architecture et mécanisme

Airflow détecte les nouveaux fichiers et en transmet la liste complète, en un seul appel, à la procédure `SP_CHARGER_FICHIERS`. La procédure retrouve les règles de chaque fichier dans une table de paramétrage, charge les fichiers dans la table cible et journalise le résultat. Cette documentation couvre la procédure Snowflake ; la partie Airflow est hors périmètre.

> Le SQL de ce dépôt n'a pas été exécuté sur Snowflake à la rédaction. Les points à valider en test sont listés en section 10.

Tous les objets sont dans `BD_LEGACY_SDD_C3.BSPOC`.

## 1. Vue d'ensemble

```mermaid
flowchart TD
    AF["Airflow<br/>liste de tous les nouveaux fichiers"] -->|"un seul appel, toute la liste"| SP["SP_CHARGER_FICHIERS"]
    META["META_TABLE_FICHIER<br/>règles : stage, pattern, table, format, mode"] --> SP
    INFO["INFORMATION_SCHEMA.COLUMNS<br/>colonnes des tables cibles"] --> SP
    SP -->|COPY INTO| TGT["Tables cibles"]
    SP -->|"1 ligne par appel"| LR["LOG_RUN"]
    SP -->|"1 ligne par fichier"| LF["LOG_FICHIER"]
    SP -->|"JSON, ou exception si échec"| AF
    LF --> V["V_FICHIERS_CHARGES<br/>fichiers déjà traités"]
    V -.->|"exclure ce qui est passé"| AF
```

La procédure est indépendante d'Airflow : elle reçoit une liste et rend un résumé. Elle peut aussi se lancer à la main, pour un test ou un rejeu.

## 2. Contrat de la procédure

```sql
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(
    P_FICHIERS     => ARRAY_CONSTRUCT('@BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT/clients_20261215.csv',
                                      '@BD_LEGACY_SDD_C3.BSPOC.STG_COMMANDE/commandes_20261215.csv'),
    P_DRY_RUN      => FALSE,   -- TRUE : indique ce qui serait chargé, sans rien charger
    P_ERREUR_SI_KO => TRUE);   -- TRUE : exception si au moins un fichier échoue
```

**Un seul appel pour toute la liste d'Airflow**, tous stages confondus : tous les fichiers d'un lot sont traités ensemble.

| Paramètre | Rôle |
| --- | --- |
| `P_FICHIERS` | `ARRAY` : la liste complète renvoyée par Airflow. Chaque élément porte son stage (voir ci-dessous). Depuis Airflow : `PARSE_JSON('[...]')::ARRAY`. |
| `P_STAGE` | Facultatif. Stage par défaut pour les éléments donnés en chemin relatif. |
| `P_DRY_RUN` | Simulation : rapprochement fichier → règle et journalisation (`A_CHARGER`), aucun chargement. |
| `P_ERREUR_SI_KO` | Si vrai et si le run est `PARTIEL` ou `KO`, la procédure lève l'exception `-20001` après avoir tout journalisé, donc la tâche Airflow passe en échec. |

Formes acceptées pour chaque élément de `P_FICHIERS` :

| Forme | Exemple |
| --- | --- |
| Chemin complet (recommandé) | `'@BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT/inbox/clients_20261215.csv'` |
| Objet | `{"stage": "BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT", "fichier": "inbox/clients_20261215.csv"}` |
| Chemin relatif (avec `P_STAGE`) | `'inbox/clients_20261215.csv'` |

Un élément sans stage exploitable est journalisé `NON_RECONNU`.

**Retour (VARIANT / JSON)** :

```json
{"run_id": "…", "statut": "OK", "stages": "STAGE_A, STAGE_B", "dry_run": false,
 "nb_fichiers_recus": 3, "nb_charges": 3, "nb_deja_charges": 0,
 "nb_erreurs": 0, "nb_non_reconnus": 0, "nb_ambigus": 0, "total_lignes": 1250}
```

| Statut du run | Signification |
| --- | --- |
| `OK` | Tous les fichiers sont chargés (ou déjà chargés) |
| `PARTIEL` | Au moins un fichier chargé et au moins un en échec, non reconnu ou ambigu |
| `KO` | Aucun fichier chargé et au moins un problème |
| `AUCUN_FICHIER` | Liste vide : rien à faire, pas une erreur |
| `DRY_RUN` | Simulation sans problème |

## 3. Table de paramétrage `META_TABLE_FICHIER`

Une ligne = une règle qui relie des fichiers d'un stage à une table cible.

| Colonne | Rôle |
| --- | --- |
| `NOM_STAGE` | Stage de la règle (doit être le stage du fichier reçu) |
| `PATTERN` | Expression régulière du chemin relatif au stage, correspondance complète (par exemple `.*clients_.*\.csv`) |
| `SCHEMA_BD`, `NOM_TABLE` | Table cible. Les colonnes sont lues dans `INFORMATION_SCHEMA`, dans l'ordre de la table |
| `MODE_CHARGEMENT` | `TRUNCATE` (défaut, remplacement atomique) ou `APPEND` |
| `TYPE_FICHIER`, `SEPARATEUR`, `SKIP_HEADER`, `FIELD_OPTIONALLY_ENCLOSED_BY`, `NULL_IF` | Format du fichier |
| `ON_ERROR` | `ABORT_STATEMENT` (défaut), `CONTINUE` ou `SKIP_FILE` |
| `ACTIF` | `FALSE` pour désactiver une règle sans la supprimer |

Les anciennes colonnes `FREQUENCE`, `YESTERDAY`, `WAREHOUSE`, `ROOT_TASK`, `PLANIFICATION` et `IS_NEW` sont supprimées (`01_tables.sql` fait un `DROP COLUMN IF EXISTS`) : il n'y a plus de tasks générées. Le warehouse utilisé est celui de la session de l'appelant.

## 4. Tables de logs

**`LOG_RUN`** : une ligne par appel.
`RUN_ID`, `DT_DEBUT`, `DT_FIN`, `STAGE`, `DRY_RUN`, `NB_FICHIERS_RECUS`, `NB_CHARGES`, `NB_DEJA_CHARGES`, `NB_ERREURS`, `NB_NON_RECONNUS`, `NB_AMBIGUS`, `TOTAL_LIGNES`, `STATUT`, `MESSAGE`.

**`LOG_FICHIER`** : une ligne par fichier reçu.

| Colonne | Contenu |
| --- | --- |
| `RUN_ID`, `STAGE`, `NOM_FICHIER` | Rattachement au run, fichier concerné |
| `TABLE_CIBLE`, `PATTERN` | Table chargée et règle appliquée |
| `STATUT` | Voir ci-dessous |
| `LIGNES_PARSEES`, `LIGNES_CHARGEES`, `LIGNES_ERREUR` | Lues dans le résultat du `COPY INTO` |
| `PREMIERE_ERREUR`, `MESSAGE` | Cause en cas d'échec |
| `QUERY_ID` | Pour retrouver le `COPY INTO` dans Snowflake |
| `DT_DEBUT`, `DT_FIN` | Horodatage |

| Statut fichier | Signification |
| --- | --- |
| `CHARGE` | Chargé correctement |
| `CHARGE_PARTIEL` | Chargé avec des lignes rejetées (`ON_ERROR = CONTINUE` ou `SKIP_FILE`) |
| `DEJA_CHARGE` | Ignoré car déjà chargé (mode `APPEND`) |
| `ERREUR` | Échec du chargement |
| `ANNULE` | Chargé dans la copie temporaire mais table non remplacée, car un autre fichier de la même table a échoué |
| `NON_RECONNU` | Aucune règle active ne correspond |
| `AMBIGU` | Plusieurs règles correspondent : le fichier est refusé |
| `A_CHARGER` | Simulation (`P_DRY_RUN`) |

La vue `V_FICHIERS_CHARGES` liste les fichiers `CHARGE`, `CHARGE_PARTIEL` ou `DEJA_CHARGE` : Airflow peut l'utiliser pour ne pas renvoyer ce qui est déjà passé.

## 5. Déroulement d'un appel

1. **Validation.** Liste non nulle, sinon exception `-20002`. Création de la ligne `LOG_RUN` (`EN_COURS`).
2. **Liste reçue.** Chaque élément est décomposé en (stage, fichier), puis dédoublonné et nettoyé (espaces, `/` initial). Les fichiers de tous les stages sont traités dans le même run.
3. **Rapprochement fichier → règle.** Un fichier correspond à une règle si son stage est celui de la règle et si `REGEXP_LIKE(fichier, PATTERN)`, pour les règles `ACTIF`.
   - 0 règle : `NON_RECONNU`, non chargé.
   - plus d'une règle : `AMBIGU`, non chargé (jamais chargé dans deux tables).
4. **Regroupement par table cible**, puis par règle (stage + pattern + format).
5. **Pour chaque table cible**, en isolation (une erreur sur une table n'arrête pas les autres) :
   - les colonnes sont lues dans `INFORMATION_SCHEMA` (table absente : tous ses fichiers en `ERREUR`) ;
   - **mode `TRUNCATE`** : création d'une copie vide `<table>_STG_<run>` (`CREATE TABLE ... LIKE ... COPY GRANTS`), chargement dedans ;
   - **mode `APPEND`** : chargement directement dans la table, `COPY INTO` standard (un fichier déjà chargé est ignoré et marqué `DEJA_CHARGE`) ;
   - le chargement est un `COPY INTO ... FILES = (liste exacte)`, par paquets de 1000 fichiers : seuls les fichiers envoyés par Airflow sont lus ;
   - le résultat du `COPY INTO` (une ligne par fichier) est lu avec `RESULT_SCAN` pour alimenter les compteurs de lignes.
6. **Fin de table, mode `TRUNCATE`.** Si aucun fichier n'est en `ERREUR` : `ALTER TABLE ... SWAP WITH ...`, la table cible est remplacée d'un coup. Sinon : la table cible n'est pas touchée, les fichiers déjà chargés dans la copie passent en `ANNULE`. La copie temporaire est supprimée dans les deux cas.
7. **Journalisation** des fichiers de la table dans `LOG_FICHIER`.
8. **Clôture.** Calcul des compteurs et du statut, mise à jour de `LOG_RUN`. Si `P_ERREUR_SI_KO` et statut `PARTIEL` ou `KO` : exception `-20001`. Sinon retour du JSON.

Une erreur SQL inattendue ferme le `LOG_RUN` en `KO` (avec le message) puis relance l'erreur.

## 6. Modes de chargement

| Mode | Chargement | En cas d'échec |
| --- | --- | --- |
| `TRUNCATE` (défaut) | Charge dans une copie vide, puis `SWAP` avec la table cible | La table cible reste intacte (ancienne version) |
| `APPEND` | `COPY INTO` direct, `FORCE = FALSE` | Dépend de `ON_ERROR` ; un fichier déjà chargé n'est jamais rechargé (suivi Snowflake, 64 jours) |

En mode `TRUNCATE`, seules les tables qui reçoivent au moins un fichier sont remplacées. La table est remplacée par le contenu des fichiers de l'appel : Airflow doit donc envoyer **tous** les fichiers du jeu de données de la table dans le même appel.

## 7. Gestion des erreurs

| Situation | Comportement |
| --- | --- |
| `ON_ERROR = ABORT_STATEMENT` (défaut) | Le premier problème dans un paquet fait échouer son `COPY INTO` : fichiers du paquet en `ERREUR`, avec le message Snowflake |
| `ON_ERROR = CONTINUE` / `SKIP_FILE` | Les lignes ou fichiers fautifs sont ignorés, le reste est chargé (`CHARGE_PARTIEL` ou `ERREUR` par fichier) |
| Un fichier en erreur, mode `TRUNCATE` | La table n'est pas remplacée ; ses autres fichiers passent en `ANNULE` |
| Table cible introuvable, configuration incohérente | Tous les fichiers de la table en `ERREUR` ; les autres tables continuent |
| Fichier absent du stage | Selon `ON_ERROR`, le `COPY INTO` échoue ou signale le fichier en `ERREUR` |

## 8. Prérequis et droits

La procédure s'exécute avec les droits de l'appelant (`EXECUTE AS CALLER`).

| Objet | Droit nécessaire |
| --- | --- |
| `META_TABLE_FICHIER`, `LOG_RUN`, `LOG_FICHIER` | `SELECT`, `INSERT`, `UPDATE` |
| Procédure | `USAGE` |
| Tables cibles | `INSERT`, `SELECT`, et `OWNERSHIP` en mode `TRUNCATE` (l'`ALTER TABLE ... SWAP` l'exige) |
| Schéma des tables cibles | `CREATE TABLE` (copie temporaire) |
| Stage | `USAGE` / `READ` |
| Warehouse | `USAGE` |

Prérequis sur les tables cibles : colonnes dans l'ordre du fichier, suivies de `NOM_FICHIER` et `DT_INSERT`.

## 9. Mise en place

1. Exécuter `sql/01_tables.sql` puis `sql/02_procedure_sp_charger_fichiers.sql`.
2. Insérer une règle dans `META_TABLE_FICHIER` (exemple dans `sql/03_exemple_utilisation.sql`).
3. Tester en `P_DRY_RUN = TRUE`, puis avec un vrai fichier.
4. Brancher l'appel dans Airflow : liste JSON en entrée, JSON ou exception en sortie.

## 10. Points à valider en test

- **`SWAP` et droits.** `SWAP` échange aussi les droits des deux tables ; la copie est créée avec `COPY GRANTS` pour que la table cible garde les siens. Vérifier que les droits sont bien conservés après un remplacement.
- **Objets liés à la table.** Streams, tables dynamiques ou clones qui pointent sur la table cible ne suivent pas toujours un `SWAP`. À vérifier s'il en existe.
- **Type de table.** `LIKE` reprend la structure ; vérifier que la table cible garde son type (permanente ou transitoire) après remplacement.
- **Résultat du `COPY INTO`.** La lecture par `RESULT_SCAN` suppose les sept premières colonnes habituelles (`file`, `status`, `rows_parsed`, `rows_loaded`, `error_limit`, `errors_seen`, `first_error`). Quand aucun fichier n'est traité, le résultat n'a qu'une colonne : le cas est géré, à confirmer.
- **Nom de fichier dans le résultat.** Le rapprochement se fait par fin de chemin (`ENDS_WITH`) entre le chemin retourné par Snowflake et le chemin reçu.
- **Exception vue par Airflow.** Le message de l'exception `-20001` est fixe ; l'identifiant du run se retrouve dans `LOG_RUN` (dernier run du stage).

## 11. Limites et évolutions

- Une table qui reçoit des fichiers de plusieurs règles doit avoir le même `MODE_CHARGEMENT` pour ces règles.
- Le chargement se fait table par table (séquentiel) sur le warehouse de l'appelant.
- Les colonnes sont lues par position ; les formats de date sont ceux par défaut de Snowflake (une colonne `DATE_FORMAT` dans le paramétrage serait la suite logique).
- Évolutions possibles : mode `MERGE` vers une table finale, archivage ou suppression des fichiers du stage après chargement, alerte par email sur statut `KO`.
