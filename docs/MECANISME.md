# Mécanisme de chargement automatisé Stage → Tables (Snowflake)

Ce mécanisme génère automatiquement, à partir d'une table de paramétrage, les tasks Snowflake qui chargent des fichiers déposés dans un stage vers des tables existantes de `BD_LEGACY_SDD_C3`. Une ligne de paramétrage décrit un flux ; une procédure transforme cette ligne en task planifiée.

> Le SQL de ce dépôt n'a pas été exécuté sur Snowflake à la rédaction. Le premier appel doit se faire en `DRY_RUN`, avec relecture des scripts générés dans `META_GEN_LOG`.

## 1. Objectif et périmètre

On veut charger de nombreux flux fichiers (CSV) sans écrire une task à la main par table. Le comportement de chaque flux (fichiers à lire, mode de chargement, planification) est une donnée, pas du code.

- **Dans le périmètre** : lecture des fichiers d'un stage, `COPY INTO` vers une table existante, choix entre ajout et rechargement complet, création et activation des tasks, journalisation.
- **Hors périmètre** : création des tables cibles et des stages, transformation métier en aval, alimentation du stage, `MERGE` vers une table finale (évolution possible).
- **Emplacement** : tous les objets du mécanisme sont dans `BD_LEGACY_SDD_C3.BSPOC`. Les tables cibles sont désignées par `SCHEMA_BD` et `NOM_TABLE` dans le paramétrage.

## 2. Architecture globale

```mermaid
flowchart LR
    INFO["INFORMATION_SCHEMA.COLUMNS<br/>colonnes des tables cibles"] -->|structure| V
    META["META_TABLE_FICHIER<br/>1 ligne = 1 flux"] --> V["V_OME_TSK_COPIE<br/>génère le CREATE TASK"]
    V --> SP["SP_GEN_TASKS_COPIE<br/>crée, active, journalise"]
    SP -->|trace| LOG["META_GEN_LOG<br/>journal"]
    SP -->|CREATE TASK| ROOT["tsk_root_*<br/>planning (cron)"]
    ROOT -->|AFTER| TASK["tsk_copie_&lt;NOM_TABLE&gt;<br/>TRUNCATE éventuel + COPY INTO"]
    STAGE["Stage<br/>fichiers CSV"] -->|lit les fichiers| TASK
    TASK -->|COPY INTO| TARGET["Table cible<br/>SCHEMA_BD.NOM_TABLE"]
```

La procédure est le seul point d'entrée : elle exécute les scripts de la vue, crée les tasks et écrit son journal. La vue lit les colonnes des tables cibles dans `INFORMATION_SCHEMA`, donc le paramétrage ne les décrit pas.

## 3. Objets du mécanisme

| Objet | Type | Rôle |
| --- | --- | --- |
| `META_TABLE_FICHIER` | Table | Paramétrage : une ligne par flux fichier à charger |
| `META_GEN_LOG` | Table | Journal de chaque exécution de la procédure |
| `V_OME_TSK_COPIE` | Vue | Construit le `CREATE OR REPLACE TASK` complet de chaque flux |
| `SP_GEN_TASKS_COPIE` | Procédure | Exécute les scripts de la vue, active les tasks, journalise |
| `tsk_root_*` | Task | Task racine qui porte la planification (créée une fois) |
| `tsk_copie_<NOM_TABLE>` | Task générée | Charge les fichiers du stage vers la table ; suffixe `_FULL` en mode `TRUNCATE` |
| `<SCHEMA_BD>.<NOM_TABLE>` | Table existante | Table cible, lue par la vue pour connaître ses colonnes |
| `INFORMATION_SCHEMA.COLUMNS` | Vue système | Source de la structure des tables cibles |

Il n'y a pas de table de description des colonnes : la vue lit la structure (noms, ordre, types) directement dans `INFORMATION_SCHEMA.COLUMNS` de `BD_LEGACY_SDD_C3`.

## 4. Dictionnaire de `META_TABLE_FICHIER`

Seules les lignes avec `IS_NEW = TRUE` sont traitées par la procédure.

| Colonne | Type | Rôle | Utilisée dans la task |
| --- | --- | --- | --- |
| `NOM_TABLE` | VARCHAR(100) | Nom de la table cible (sans préfixe) | Oui, `COPY INTO` et nom de la task |
| `SCHEMA_BD` | VARCHAR(100) | Schéma de la table cible et de la task | Oui |
| `PATTERN` | VARCHAR(200) | Expression régulière des fichiers à lire dans le stage | Oui, clause `PATTERN` |
| `NOM_STAGE` | VARCHAR(200) | Stage source, nom complet (`BD.SCHEMA.STAGE`) | Oui, `FROM @stage` |
| `MODE_CHARGEMENT` | VARCHAR(100) | `APPEND`, ou `TRUNCATE` / `FULL` pour un rechargement complet | Oui |
| `TYPE_FICHIER` | VARCHAR(100) | Type de fichier (`CSV`) | Oui, `FILE_FORMAT` |
| `SEPARATEUR` | VARCHAR(1) | Séparateur de champs | Oui |
| `SKIP_HEADER` | NUMBER | Nombre de lignes d'en-tête à ignorer (0 si vide) | Oui |
| `FIELD_OPTIONALLY_ENCLOSED_BY` | VARCHAR(4) | Délimiteur de texte, par exemple `"` (`NONE` si vide) | Oui |
| `NULL_IF` | BOOLEAN | Si vrai, les chaînes vides deviennent `NULL` | Oui |
| `WAREHOUSE` | VARCHAR(200) | Warehouse qui exécute la task | Oui |
| `ROOT_TASK` | VARCHAR(100) | Nom court de la task parente (même schéma) ; vide = task autonome | Oui, `AFTER` ou `SCHEDULE` |
| `PLANIFICATION` | VARCHAR(50) | Expression cron, utilisée seulement si `ROOT_TASK` est vide | Oui, `SCHEDULE` |
| `IS_NEW` | BOOLEAN | `TRUE` = flux à (re)générer ; repassé à `FALSE` après activation | Pilote la procédure |
| `FREQUENCE`, `YESTERDAY` | VARCHAR(1) | Réservées (gestion des dates dans le pattern), non utilisées aujourd'hui | Non |

## 5. Modes de chargement

| Mode | Avant le `COPY INTO` | `FORCE` | Effet |
| --- | --- | --- | --- |
| `APPEND` | Rien | `FALSE` | Seuls les fichiers jamais chargés sont lus ; la table s'accumule |
| `TRUNCATE` ou `FULL` | `TRUNCATE TABLE` sur la table cible | `TRUE` | Tous les fichiers du pattern sont relus ; la table est remplacée |

Snowflake mémorise les fichiers déjà chargés dans une table pendant 64 jours. Avec `FORCE = FALSE`, un fichier déjà chargé n'est pas rechargé : c'est ce qu'il faut en `APPEND`. Avec `FORCE = TRUE`, tous les fichiers sont relus à chaque exécution ; combiné à un `APPEND`, cela créerait des doublons. En mode `TRUNCATE`, la table est vidée juste avant, donc relire tous les fichiers est voulu.

**Attention** : le mode `TRUNCATE` vide directement la table cible. Ne le positionner que sur des tables rechargées intégralement à chaque passage.

## 6. Anatomie du script de task généré

Pour une table `CLIENT` en mode `TRUNCATE` (exemple mis en forme pour la lecture) :

```sql
CREATE OR REPLACE TASK BD_LEGACY_SDD_C3.BSPOC.tsk_copie_CLIENT_FULL
  WAREHOUSE = WH_XXX
  AFTER BD_LEGACY_SDD_C3.BSPOC.tsk_root_quotidien
AS
BEGIN
  ALTER SESSION SET TIMEZONE = 'Europe/Paris';
  TRUNCATE TABLE BD_LEGACY_SDD_C3.BSPOC.CLIENT;
  COPY INTO BD_LEGACY_SDD_C3.BSPOC.CLIENT (ID_CLIENT, NOM, DT_CREATION, NOM_FICHIER, DT_INSERT)
  FROM (
    SELECT t.$1::NUMBER(18,0), t.$2, t.$3::DATE,
           REGEXP_SUBSTR(METADATA$FILENAME, '[^/]+$') AS NOM_FICHIER,
           CURRENT_TIMESTAMP() AS DT_INSERT
    FROM @BD_LEGACY_SDD_C3.BSPOC.STG_XXX t)
  FILE_FORMAT = (TYPE=CSV, FIELD_DELIMITER=';', RECORD_DELIMITER='\n', SKIP_HEADER=1,
                 FIELD_OPTIONALLY_ENCLOSED_BY='"', MULTI_LINE=TRUE, ESCAPE='\\',
                 ESCAPE_UNENCLOSED_FIELD=NONE, EMPTY_FIELD_AS_NULL=TRUE, TRIM_SPACE=TRUE,
                 NULL_IF = (''))
  PATTERN = '.*client_.*\.csv' FORCE = TRUE ON_ERROR='CONTINUE';
END;
```

| Partie du script | Origine |
| --- | --- |
| Nom de la task | `tsk_copie_` + `NOM_TABLE`, suffixe `_FULL` si mode `TRUNCATE` |
| `AFTER <parent>` ou `SCHEDULE` | `ROOT_TASK` renseigné : `AFTER` ; sinon `PLANIFICATION` : `SCHEDULE='USING CRON ...'` |
| `WAREHOUSE` | Colonne `WAREHOUSE` |
| `TRUNCATE TABLE` | Présent seulement en mode `TRUNCATE` / `FULL` |
| Liste des colonnes `INTO (...)` | Noms des colonnes de la table cible, dans l'ordre (`ORDINAL_POSITION`), plus `NOM_FICHIER` et `DT_INSERT` |
| `t.$1, t.$2, ...` | Position de chaque colonne dans le fichier = position dans la table |
| Cast (`::NUMBER(p,s)`, `::DATE`...) | Type de la colonne cible ; les colonnes `TEXT` ne sont pas castées |
| `NOM_FICHIER` | Nom du fichier lu, extrait de `METADATA$FILENAME` |
| `DT_INSERT` | Horodatage du chargement |
| `FILE_FORMAT` | Colonnes `TYPE_FICHIER`, `SEPARATEUR`, `SKIP_HEADER`, `FIELD_OPTIONALLY_ENCLOSED_BY`, `NULL_IF` |
| `PATTERN`, `FORCE` | Colonne `PATTERN` ; `FORCE` selon le mode |
| `ON_ERROR='CONTINUE'` | Une ligne en erreur est ignorée, le reste du fichier est chargé |

**Hypothèses sur la table cible.** Ses colonnes sont dans l'ordre des colonnes du fichier, et se terminent par `NOM_FICHIER` et `DT_INSERT`. Les dates sont lues avec le format par défaut de Snowflake.

## 7. Fonctionnement de la procédure

`SP_GEN_TASKS_COPIE` ne contient aucune logique métier : elle exécute les scripts de la vue, active les tasks créées et trace le tout. Elle s'exécute avec les droits de l'appelant (`EXECUTE AS CALLER`).

| Paramètre | Valeur par défaut | Rôle |
| --- | --- | --- |
| `P_SCHEMA_BD` | obligatoire | Schéma des flux à traiter |
| `P_NOM_TABLE` | `NULL` | Un seul flux ; `NULL` = tous les flux `IS_NEW` du schéma |
| `P_DRY_RUN` | `TRUE` | `TRUE` : génère et journalise les scripts sans rien créer ; `FALSE` : crée et active |

Déroulement d'un appel :

1. **Identifiant d'exécution.** Un `RUN_ID` unique (UUID) relie toutes les lignes du journal de l'appel.
2. **Contrôle des tables.** Les flux `IS_NEW` du schéma absents de la vue (table cible introuvable ou sans colonnes) sont journalisés en `ERROR`.
3. **Boucle de création**, flux par flux :
    - en `DRY_RUN`, le script est seulement écrit dans le journal (statut `DRY_RUN`) ;
    - sinon, la task parente est suspendue (obligatoire pour lui ajouter un enfant), le `CREATE OR REPLACE TASK` est exécuté, puis journalisé (statut `CREATED`) ;
    - une erreur sur un flux est capturée et journalisée (statut `ERROR`, avec le message Snowflake) sans arrêter les autres flux.
4. **Activation** (hors `DRY_RUN`) : pour une task rattachée à un parent, `SYSTEM$TASK_DEPENDENTS_ENABLE` reprend les enfants, puis le parent est repris ; pour une task autonome, elle est reprise directement. Les lignes passent en `RESUMED`.
5. **Mise à jour du paramétrage.** Les flux dont la task est `RESUMED` repassent à `IS_NEW = FALSE`.
6. **Retour.** Une chaîne de synthèse : `RUN_ID`, nombre de flux en succès (`OK`) et en erreur (`KO`), mention `DRY_RUN` le cas échéant.

La procédure est relançable : un flux en erreur garde `IS_NEW = TRUE` et sera retenté au prochain appel.

## 8. Hiérarchie des tasks

```mermaid
flowchart TD
    ROOT["tsk_root_quotidien<br/>SCHEDULE = USING CRON ..."]
    ROOT -->|AFTER| A["tsk_copie_&lt;TABLE_A&gt;<br/>mode APPEND"]
    ROOT -->|AFTER| B["tsk_copie_&lt;TABLE_B&gt;_FULL<br/>mode TRUNCATE"]
    ROOT -->|AFTER| C["tsk_copie_&lt;TABLE_C&gt;<br/>mode APPEND"]
```

- **Rattachement.** `ROOT_TASK` renseigné : la task est créée avec `AFTER <parent>`. Vide : la task est autonome et porte son propre `SCHEDULE` issu de `PLANIFICATION`.
- **Parallélisme.** Les enfants d'un même parent démarrent ensemble ; chacun charge sa propre table.
- **Ordre de création.** La procédure suspend le parent, crée les enfants, reprend les enfants (`SYSTEM$TASK_DEPENDENTS_ENABLE`), puis reprend le parent. Snowflake interdit d'ajouter un enfant à une racine active.
- **Racine.** Elle n'est pas générée : elle se crée une fois à la main, avec le warehouse et le cron voulus.

## 9. Mode opératoire

Voir [`sql/04_exemple_utilisation.sql`](../sql/04_exemple_utilisation.sql). Ordre de déploiement : `01_tables.sql`, `02_vue_v_ome_tsk_copie.sql`, `03_procedure_sp_gen_tasks_copie.sql`.

1. **Prérequis (une seule fois)** : créer la task racine qui porte le planning.
2. **Déclarer le flux** : une ligne dans `META_TABLE_FICHIER`, avec `IS_NEW = TRUE`.
3. **Vérifier sans rien créer** : `CALL SP_GEN_TASKS_COPIE('BSPOC', NULL, TRUE)`, puis relire `META_GEN_LOG`.
4. **Créer et activer** : `CALL SP_GEN_TASKS_COPIE('BSPOC', NULL, FALSE)`.

| Besoin | Action |
| --- | --- |
| Modifier un flux (pattern, mode, séparateur...) | Mettre à jour la ligne, remettre `IS_NEW = TRUE`, relancer la procédure |
| Traiter un seul flux | Passer `P_NOM_TABLE`, par exemple `SP_GEN_TASKS_COPIE('BSPOC', 'MA_TABLE', FALSE)` |
| Ajouter une colonne à la table cible | La modifier dans Snowflake, remettre `IS_NEW = TRUE`, relancer : la liste des colonnes est relue |
| Un flux est en `ERROR` | Lire `MESSAGE` dans `META_GEN_LOG`, corriger, relancer : `IS_NEW` est resté à `TRUE` |

## 10. Journal et supervision

`META_GEN_LOG` reçoit une ligne par flux et par appel de la procédure.

| Colonne | Contenu |
| --- | --- |
| `RUN_ID` | Identifiant de l'appel (UUID), retourné par la procédure |
| `DT_RUN` | Date et heure de la ligne |
| `NOM_TABLE` | Flux concerné |
| `TASK_FQN`, `ROOT_FQN` | Task créée et task parente, noms complets |
| `STATUT` | `DRY_RUN`, `CREATED`, `RESUMED` ou `ERROR` |
| `MESSAGE` | Message d'erreur Snowflake en cas d'`ERROR` |
| `SCRIPT` | Script `CREATE TASK` généré |

Pour suivre les chargements eux-mêmes : `INFORMATION_SCHEMA.TASK_HISTORY` (statut et erreur de chaque exécution de task) et `INFORMATION_SCHEMA.COPY_HISTORY` (fichiers chargés, lignes, erreurs par table). La colonne `NOM_FICHIER` de chaque table cible donne le fichier d'origine d'une ligne ; `DT_INSERT` la date de chargement.

## 11. Prérequis et droits

| Objet | Droit nécessaire | Pourquoi |
| --- | --- | --- |
| Schéma de chaque table cible | `CREATE TASK` | Créer les tasks dans le schéma de la table |
| Compte | `EXECUTE TASK` | Activer (`RESUME`) les tasks |
| Task parente | `OPERATE` ou `OWNERSHIP` | La suspendre puis la reprendre |
| Table cible | `INSERT` (et `TRUNCATE` en mode `TRUNCATE`) | Charger et vider la table |
| Stage | `USAGE` (lecture) | Lire les fichiers |
| Warehouse | `USAGE` | Exécuter les tasks |
| Tables `META_*` et vue | `SELECT`, `INSERT`, `UPDATE` | Lire le paramétrage, écrire le journal, remettre `IS_NEW` à `FALSE` |

Autres prérequis : les tables cibles et les stages existent avant l'appel ; les colonnes de la table cible sont dans l'ordre du fichier, suivies de `NOM_FICHIER` et `DT_INSERT` ; la task racine existe avant de créer ses enfants.

## 12. Limites et évolutions

**Limites actuelles**

- Les colonnes sont lues par position : la table cible doit refléter exactement l'ordre des colonnes du fichier.
- Un seul type de fichier est géré avec les options CSV prévues ; les formats de date sont ceux par défaut de Snowflake.
- La base `BD_LEGACY_SDD_C3` est fixée en dur dans la vue ; les tables cibles peuvent être dans plusieurs schémas mais pas dans une autre base.
- `FREQUENCE` et `YESTERDAY` sont réservées mais pas encore exploitées : le `PATTERN` est statique.
- Le mode `TRUNCATE` n'est pas transactionnel avec le chargement : si le `COPY INTO` échoue après le vidage, la table reste vide jusqu'à la prochaine exécution.
- Pas de procédure de suppression : un flux désactivé doit voir sa task supprimée à la main (`ALTER TASK ... SUSPEND`, puis `DROP TASK`).

**Évolutions possibles**

| Évolution | Principe |
| --- | --- |
| Mode `MERGE` | Charger puis fusionner vers une table finale sur une clé (colonne `IS_PK`) |
| Dates dans le pattern | Jeton de date dans `PATTERN`, résolu à l'exécution via `FREQUENCE` / `YESTERDAY` |
| Format de date par flux | Colonne `DATE_FORMAT` dans `META_TABLE_FICHIER`, passée au `FILE_FORMAT` |
| Suppression de flux | Procédure qui suspend et supprime les tasks d'un flux désactivé |
| Création de la table cible | Génération depuis `INFER_SCHEMA` sur le stage |
