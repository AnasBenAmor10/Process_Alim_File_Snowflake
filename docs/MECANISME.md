# Mécanisme de chargement automatisé Stage → Tables (Snowflake)

Ce mécanisme génère automatiquement, à partir d'une table de paramétrage, les tasks Snowflake qui chargent des fichiers déposés dans un stage vers des tables existantes de `BD_LEGACY_SDD_C3`. Une ligne de paramétrage décrit un flux ; une procédure retourne le script SQL de la task correspondante, que l'on copie puis exécute.

> Le SQL de ce dépôt n'a pas été exécuté sur Snowflake à la rédaction. Relire le script retourné par `SP_GEN_SCRIPT_TASKS` avant de l'exécuter.


## 1. Objectif et périmètre

On veut charger de nombreux flux fichiers (CSV) sans écrire une task à la main par table. Le comportement de chaque flux (fichiers à lire, mode de chargement, planification) est une donnée, pas du code.

- **Dans le périmètre** : lecture des fichiers d'un stage, `COPY INTO` vers une table existante, choix entre ajout et rechargement complet, génération du script de création et d'activation des tasks.
- **Hors périmètre** : création des tables cibles et des stages, transformation métier en aval, alimentation du stage, `MERGE` vers une table finale (évolution possible).
- **Emplacement** : tous les objets du mécanisme sont dans `BD_LEGACY_SDD_C3.BSPOC`. Les tables cibles sont désignées par `SCHEMA_BD` et `NOM_TABLE` dans le paramétrage.

## 2. Architecture globale

```mermaid
flowchart LR
    INFO["INFORMATION_SCHEMA.COLUMNS<br/>colonnes des tables cibles"] -->|structure| V
    META["META_TABLE_FICHIER<br/>1 ligne = 1 flux"] --> V["V_OME_TSK_COPIE<br/>génère le CREATE TASK"]
    V --> SP["SP_GEN_SCRIPT_TASKS<br/>retourne le script (texte)"]
    SP -->|copier, exécuter| USER["Toi<br/>worksheet Snowflake"]
    USER -->|CREATE TASK| ROOT["tsk_root_*<br/>planning (cron)"]
    ROOT -->|AFTER| TASK["tsk_copie_&lt;NOM_TABLE&gt;<br/>TRUNCATE éventuel + COPY INTO"]
    STAGE["Stage<br/>fichiers CSV"] -->|lit les fichiers| TASK
    TASK -->|COPY INTO| TARGET["Table cible<br/>SCHEMA_BD.NOM_TABLE"]
```

La procédure ne crée rien : elle retourne un texte SQL que l'on copie et exécute. La vue lit les colonnes des tables cibles dans `INFORMATION_SCHEMA`, donc le paramétrage ne les décrit pas.

## 3. Objets du mécanisme

| Objet | Type | Rôle |
| --- | --- | --- |
| `META_TABLE_FICHIER` | Table | Paramétrage : une ligne par flux fichier à charger |
| `V_OME_TSK_COPIE` | Vue | Construit le `CREATE OR REPLACE TASK` complet de chaque flux |
| `SP_GEN_SCRIPT_TASKS` | Procédure | Retourne le script complet (suspension, création, activation), sans rien créer |
| `tsk_root_*` | Task | Task racine qui porte la planification (créée une fois, à la main) |
| `tsk_copie_<NOM_TABLE>` | Task générée | Charge les fichiers du stage vers la table ; suffixe `_FULL` en mode `TRUNCATE` |
| `<SCHEMA_BD>.<NOM_TABLE>` | Table existante | Table cible, lue par la vue pour connaître ses colonnes |
| `INFORMATION_SCHEMA.COLUMNS` | Vue système | Source de la structure des tables cibles |

Il n'y a pas de table de description des colonnes ni de table de journal : la vue lit la structure (noms, ordre, types) dans `INFORMATION_SCHEMA.COLUMNS` de `BD_LEGACY_SDD_C3`.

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

`SP_GEN_SCRIPT_TASKS` ne fait que lire : elle n'écrit ni task, ni journal, et ne modifie pas `IS_NEW`. Elle s'exécute avec les droits de l'appelant (`EXECUTE AS CALLER`).

| Paramètre | Valeur par défaut | Rôle |
| --- | --- | --- |
| `P_SCHEMA_BD` | obligatoire | Schéma des flux à traiter |
| `P_NOM_TABLE` | `NULL` | Un seul flux ; `NULL` = tous les flux `IS_NEW = TRUE` du schéma |

Elle retourne une cellule de texte en trois blocs :

1. **Suspendre les tasks parentes** : un `ALTER TASK IF EXISTS <parent> SUSPEND` par parent (obligatoire pour ajouter un enfant).
2. **Créer les tasks** : le `CREATE OR REPLACE TASK` de chaque flux, précédé d'un commentaire avec le nom de la table.
3. **Activer les tasks** : `ALTER TASK <task> RESUME` pour les tasks autonomes ; `SYSTEM$TASK_DEPENDENTS_ENABLE` puis `ALTER TASK <parent> RESUME` pour les parents.

Si aucun flux ne correspond (ou si la table cible est introuvable), elle retourne un message à la place du script. Comme `IS_NEW` n'est pas modifié, les mêmes flux ressortent à chaque appel : passer `IS_NEW` à `FALSE` après déploiement.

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
- **Ordre de création.** Le script généré suspend le parent, crée les enfants, reprend les enfants (`SYSTEM$TASK_DEPENDENTS_ENABLE`), puis reprend le parent. Snowflake interdit d'ajouter un enfant à une racine active.
- **Racine.** Elle n'est pas générée : elle se crée une fois à la main, avec le warehouse et le cron voulus.

## 9. Mise en place pas à pas

Voir [`sql/04_exemple_utilisation.sql`](../sql/04_exemple_utilisation.sql). `WH_XXX`, `STG_XXX` et `MA_TABLE` sont des exemples à remplacer.

1. **Créer les objets** : exécuter `sql/01_tables.sql`, `sql/02_vue_v_ome_tsk_copie.sql`, `sql/03_procedure_sp_gen_script_tasks.sql`.
2. **Créer la task racine** (une seule fois) : elle porte le warehouse et le cron.
3. **Déclarer le flux** : une ligne dans `META_TABLE_FICHIER`, avec `IS_NEW = TRUE`.
4. **Générer le script** : `CALL SP_GEN_SCRIPT_TASKS('BSPOC')` (ou avec un nom de table).
5. **Copier et exécuter** : cliquer sur la cellule du résultat, copier, coller dans un worksheet, relire, exécuter.
6. **Marquer le flux déployé** (facultatif) : `UPDATE META_TABLE_FICHIER SET IS_NEW = FALSE WHERE NOM_TABLE = ...`.
7. **Tester** : `EXECUTE TASK tsk_copie_<NOM_TABLE>` (suffixe `_FULL` en mode `TRUNCATE`).
8. **Vérifier** : `TASK_HISTORY`, `COPY_HISTORY` et `SELECT` sur la table (voir section 10).

| Besoin | Action |
| --- | --- |
| Modifier un flux (pattern, mode, séparateur...) | Mettre à jour la ligne, remettre `IS_NEW = TRUE`, refaire les étapes 4 et 5 |
| Traiter un seul flux | Passer `P_NOM_TABLE`, par exemple `SP_GEN_SCRIPT_TASKS('BSPOC', 'MA_TABLE')` |
| Ajouter une colonne à la table cible | La modifier dans Snowflake, remettre `IS_NEW = TRUE`, refaire les étapes 4 et 5 : la liste des colonnes est relue |
| La procédure retourne un message au lieu d'un script | Vérifier `IS_NEW = TRUE`, le `SCHEMA_BD`, et que la table cible existe |

## 10. Supervision

Il n'y a pas de journal propre au mécanisme : on s'appuie sur l'historique natif de Snowflake.

```sql
-- Exécutions de la task
SELECT NAME, STATE, ERROR_MESSAGE, SCHEDULED_TIME, COMPLETED_TIME
FROM TABLE(BD_LEGACY_SDD_C3.INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'TSK_COPIE_MA_TABLE_FULL'))
ORDER BY SCHEDULED_TIME DESC;

-- Fichiers chargés par table
SELECT FILE_NAME, STATUS, ROW_COUNT, FIRST_ERROR_MESSAGE
FROM TABLE(BD_LEGACY_SDD_C3.INFORMATION_SCHEMA.COPY_HISTORY(
        TABLE_NAME => 'BSPOC.MA_TABLE', START_TIME => DATEADD(hour, -24, CURRENT_TIMESTAMP())));
```

La colonne `NOM_FICHIER` de chaque table cible donne le fichier d'origine d'une ligne ; `DT_INSERT` la date de chargement.

## 11. Prérequis et droits

La procédure ne fait que lire. Les droits ci-dessous concernent le rôle qui exécute le script copié, puis les tasks.

| Objet | Droit nécessaire | Pourquoi |
| --- | --- | --- |
| `META_TABLE_FICHIER`, vue, procédure | `SELECT` / `USAGE` | Générer le script |
| `INFORMATION_SCHEMA` de la base | Lecture | Lire les colonnes des tables cibles |
| Schéma de chaque table cible | `CREATE TASK` | Créer les tasks dans le schéma de la table |
| Compte | `EXECUTE TASK` | Activer (`RESUME`) et lancer les tasks |
| Task parente | `OPERATE` ou `OWNERSHIP` | La suspendre puis la reprendre |
| Table cible | `INSERT` (et `TRUNCATE` en mode `TRUNCATE`) | Charger et vider la table |
| Stage | `USAGE` (lecture) | Lire les fichiers |
| Warehouse | `USAGE` | Exécuter les tasks |

Autres prérequis : les tables cibles et les stages existent avant l'appel ; les colonnes de la table cible sont dans l'ordre du fichier, suivies de `NOM_FICHIER` et `DT_INSERT` ; la task racine existe avant d'exécuter le script.

## 12. Limites et évolutions

**Limites actuelles**

- Les colonnes sont lues par position : la table cible doit refléter exactement l'ordre des colonnes du fichier.
- Un seul type de fichier est géré avec les options CSV prévues ; les formats de date sont ceux par défaut de Snowflake.
- La base `BD_LEGACY_SDD_C3` est fixée en dur dans la vue ; les tables cibles peuvent être dans plusieurs schémas mais pas dans une autre base.
- `FREQUENCE` et `YESTERDAY` sont réservées mais pas encore exploitées : le `PATTERN` est statique.
- Le mode `TRUNCATE` n'est pas transactionnel avec le chargement : si le `COPY INTO` échoue après le vidage, la table reste vide jusqu'à la prochaine exécution.
- Le script est à copier et exécuter à la main ; `IS_NEW` n'est pas mis à jour automatiquement.
- Pas de génération de script de suppression : un flux retiré doit voir sa task supprimée à la main (`ALTER TASK ... SUSPEND`, puis `DROP TASK`).

**Évolutions possibles**

| Évolution | Principe |
| --- | --- |
| Mode `MERGE` | Charger puis fusionner vers une table finale sur une clé (colonne `IS_PK`) |
| Dates dans le pattern | Jeton de date dans `PATTERN`, résolu à l'exécution via `FREQUENCE` / `YESTERDAY` |
| Format de date par flux | Colonne `DATE_FORMAT` dans `META_TABLE_FICHIER`, passée au `FILE_FORMAT` |
| Suppression de flux | Script `SUSPEND` / `DROP TASK` pour les flux retirés |
| Création de la table cible | Génération depuis `INFER_SCHEMA` sur le stage |
