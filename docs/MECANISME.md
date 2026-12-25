# Mécanisme de chargement de fichiers (version 2)

## 1. Vue d'ensemble

```mermaid
flowchart TD
    A[Airflow : liste des nouveaux fichiers] --> B[SP_CHARGER_FICHIERS]
    B --> C{Règle trouvée dans META_CHARGEMENT_FICHIER ?}
    C -- non ou plusieurs --> X1[NON_RECONNU / AMBIGU]
    C -- oui --> D{Déjà chargé en APPEND ?}
    D -- oui --> X2[DEJA_CHARGE]
    D -- non --> E[Regroupement par table cible]
    E --> F[SP_CHGT_PREPARER_FICHIER, pour chaque fichier]
    F --> G{XLSX ?}
    G -- oui --> H[SP_CHGT_CONVERTIR_XLSX_EN_CSV vers le sous-dossier _conversion_chgt du stage source]
    G -- non --> I[COPY brut]
    H --> I
    I --> J[Contrôles : en-tête, colonnes, types, longueurs, NULL, lignes]
    J -- erreur --> K[Fichier ERREUR, anomalies dans LOG_CHARGEMENT_ERREUR]
    J -- ok --> L[Lignes ajoutées à la table temporaire TMP_CHGT_CIBLE]
    L --> M{Tous les fichiers de la table VALIDE ?}
    K --> M
    M -- non --> N[Fichiers valides ANNULE, table finale inchangée]
    M -- oui --> O[Création de la table si absente]
    O --> P[BEGIN ; INSERT OVERWRITE ou INSERT depuis TMP_CHGT_CIBLE ; contrôle des comptes ; COMMIT]
    P -- échec --> Q[ROLLBACK, table finale inchangée, fichiers ERREUR]
    P -- ok --> R[CHARGE ou CHARGE_AVEC_AVERTISSEMENT]
    N --> S[Suppression des tables temporaires et des CSV convertis]
    Q --> S
    R --> S
    S --> T[Bilan dans la vue V_CHARGEMENT_EXECUTION, JSON rendu à Airflow]
```

Principes :

- **La table finale n'est jamais touchée tant que tout n'est pas valide.** Les fichiers sont d'abord chargés et contrôlés dans une table temporaire qui a exactement les types de la table finale.
- **Tout ou rien par table.** Si un fichier d'une table est en erreur, aucun fichier de cette table n'est écrit (les autres passent `ANNULE`). Les autres tables du même appel sont traitées normalement.
- **Écriture finale** : `INSERT OVERWRITE INTO <table> SELECT ... FROM TMP_CHGT_CIBLE` (mode `OVERWRITE`) ou `INSERT INTO` (mode `APPEND`), dans une transaction. Le nombre de lignes écrites est comparé au nombre de lignes en table temporaire avant le `COMMIT` ; en cas d'écart, `ROLLBACK`.
- **Pas de `TRUNCATE`, pas de `SWAP`** : la table finale garde son propriétaire, ses droits, ses commentaires et son historique Time Travel.
- **Aucune table temporaire ne reste** après l'appel : ce sont des tables `TEMPORARY`, supprimées explicitement en fin de traitement (et de toute façon à la fin de la session).

## 2. Objets

Tous les objets sont dans le schéma `ED_UPLOADS` de `BD_LEGACY_SDD_C3`.

Déploiement : `sql/01` à `sql/04` dans l'ordre, ou `livrable/ED_UPLOADS_SCRIPT_COMPLET.sql`, qui réunit les quatre en un seul script (même contenu).

**Noms des objets.** Chaque script commence par `USE DATABASE BD_LEGACY_SDD_C3; USE SCHEMA ED_UPLOADS;` : c'est le seul endroit où la base apparaît. Les `CREATE` portent le nom seul (`CREATE TABLE IF NOT EXISTS META_CHARGEMENT_FICHIER`). Dans le code des procédures, les objets sont préfixés par le schéma seul (`ED_UPLOADS.META_CHARGEMENT_FICHIER`). Les procédures tournent avec les droits de l'appelant : **la session qui les appelle doit avoir `BD_LEGACY_SDD_C3` comme base courante** (connexion Airflow avec `database = BD_LEGACY_SDD_C3`, ou `USE DATABASE` avant l'appel). Une `TABLE_CIBLE` sans base est complétée avec cette base courante.

| Objet | Type | Rôle |
| --- | --- | --- |
| `META_CHARGEMENT_FICHIER` | table | Une ligne par règle : quel fichier va dans quelle table, et comment le lire |
| `V_CHARGEMENT_EXECUTION` | vue | Une ligne par appel de `SP_CHARGER_FICHIERS`, calculée depuis `LOG_CHARGEMENT_FICHIER` |
| `LOG_CHARGEMENT_FICHIER` | table | Une ligne par fichier et par appel : statut, comptes de lignes, table créée ou non |
| `LOG_CHARGEMENT_ERREUR` | table | Une ligne par anomalie : niveau, code, colonne, nombre de lignes, première ligne, exemple de valeur |
| `FN_CHGT_NORMALISER_NOM` | fonction | Normalise un nom de colonne (majuscules, sans accent, `_`) |
| `FN_CHGT_LITTERAL` | fonction | Échappe une valeur pour la mettre dans du SQL dynamique |
| `FN_CHGT_TYPE_SQL` | fonction | Rend le type SQL complet d'une colonne (`NUMBER(10,2)`, `VARCHAR(50)`) |
| `FN_CHGT_MAINTENANT` | fonction | Heure de Paris sans fuseau, pour toutes les dates des logs |
| `SP_CHGT_NETTOYER_CONVERSIONS` | procédure | Supprime les CSV temporaires issus des XLSX en fin d'appel |
| `SP_CHGT_CONVERTIR_XLSX_EN_CSV` | procédure Python | Convertit une feuille XLSX en CSV |
| `SP_CHGT_PREPARER_FICHIER` | procédure | Lit et contrôle un fichier, remplit la table temporaire |
| `SP_CHARGER_FICHIERS` | procédure | Point d'entrée : orchestre tout l'appel |

## 3. Table de règles `META_CHARGEMENT_FICHIER`

12 colonnes, dont **3 obligatoires**. Tout le reste a une valeur par défaut adaptée au cas courant (CSV `;`, en-tête en ligne 1, table remplacée).

| Colonne | Défaut | Rôle |
| --- | --- | --- |
| `NOM_STAGE` | obligatoire | Stage où arrive le fichier (`BASE.SCHEMA.STAGE`) |
| `PATTERN_FICHIER` | obligatoire | Expression régulière sur le chemin du fichier dans le stage |
| `TABLE_CIBLE` | obligatoire | `TABLE`, `SCHEMA.TABLE` ou `BASE.SCHEMA.TABLE` (base par défaut : base courante de la session, `BD_LEGACY_SDD_C3` ; schéma par défaut `ED_UPLOADS` ; une table dans un autre schéma, par exemple celui lu par dbt, s'écrit `BSPOC.CLIENT`) |
| `SEPARATEUR` | `;` | Séparateur de champs (`TAB` pour tabulation) |
| `LIGNE_ENTETE` | `1` | Numéro de la ligne d'en-tête : `3` = deux lignes de titre puis l'en-tête ; `0` = pas d'en-tête (contrôle par position) |
| `MODE_CHARGEMENT` | `OVERWRITE` | `OVERWRITE` (remplace le contenu) ou `APPEND` (ajoute) |
| `FEUILLE_XLSX` | NULL | Feuille à lire (NULL = première feuille) |
| `OPTIONS` | NULL | Réglages rares, en JSON (liste ci-dessous) |
| `ACTIF` | `TRUE` | Règle utilisée ou non |
| `COMMENTAIRE` | NULL | Libellé libre |
| `ID_REGLE`, `DT_CREATION` | automatiques | |

Exemple, cas courant :

```sql
INSERT INTO ED_UPLOADS.META_CHARGEMENT_FICHIER (NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE)
VALUES ('BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT', 'clients_[0-9]{8}[.]csv', 'ED_UPLOADS.CLIENT');
```

**Clés de `OPTIONS`** (toutes facultatives, en minuscules ou majuscules). Une clé inconnue, par exemple une faute de frappe, met le fichier en erreur `CONFIG_INVALIDE` au lieu d'être ignorée en silence.

| Clé | Défaut | Rôle |
| --- | --- | --- |
| `encodage` | `UTF8` | `UTF8`, `ISO-8859-1`, `WINDOWS1252`... |
| `delimiteur_texte` | `"` | Caractère qui entoure les textes ; `""` = aucun |
| `valeurs_null` | `""` | Valeurs lues comme NULL, séparées par `|` (ex. `NULL|N/A`) ; un champ vide est toujours NULL |
| `separateur_decimal` | `.` | `.` ou `,` |
| `format_date` / `format_timestamp` | `AUTO` | Formats Snowflake (`DD/MM/YYYY`...) |
| `supprimer_espaces` | `true` | Retire les espaces autour des valeurs |
| `lignes_a_ignorer` | `0` | Fichier **sans** en-tête (`LIGNE_ENTETE = 0`) précédé de lignes de titre |
| `accepter_fichier_vide` | `false` | Fichier sans ligne de données = succès (`true`) ou erreur (`false`) |
| `seuil_lignes_rejetees` | `5` | Pourcentage maximum de lignes écartées (illisibles, mal formées, valeurs en défaut), calculé sur les lignes de données lues (hors en-tête et lignes vides) ; au-delà, le fichier est refusé (`TROP_DE_LIGNES_ECARTEES`). Valeur entre 0 et 100, décimales possibles |
| `typage_creation` | `VARCHAR` | Table créée : tout en `VARCHAR`, ou `INFERE` (types déduits des valeurs) |
| `format` | `AUTO` | `AUTO` (selon l'extension), `CSV` ou `XLSX` |

Snowflake refuse `PARSE_JSON` dans `VALUES` : pour renseigner `OPTIONS`, utiliser `INSERT ... SELECT` (exemples dans `sql/05`).

**Règles fixes** (demandes du tech lead, plus de paramètre) : colonne manquante = erreur ; colonne en plus = chargée avec avertissement ; ordre des colonnes changé = erreur ; table absente = créée à partir du fichier.

Un fichier doit correspondre à **une seule** règle active (stage et pattern). Plusieurs règles peuvent viser la même table.

## 4. Déroulé détaillé

### 4.1 `SP_CHARGER_FICHIERS`

1. Crée l'identifiant d'exécution (`ID_EXECUTION`), repris dans toutes les lignes de log de l'appel.
2. Lit la liste : chaîne `@BASE.SCHEMA.STAGE/chemin`, chaîne relative avec `P_STAGE`, ou objet `{"stage": ..., "fichier": ...}`.
3. Cherche la règle de chaque fichier : `NON_RECONNU` si aucune, `AMBIGU` si plusieurs, `DEJA_CHARGE` si le fichier a déjà été chargé en `APPEND` (sauf `P_FORCER = TRUE`).
4. Pour chaque table cible :
   - contrôle la règle (nom de table, mode) : `CONFIG_INVALIDE` sinon ;
   - lit la structure de la table dans `INFORMATION_SCHEMA.COLUMNS` (table absente : elle sera créée) ;
   - table existante : crée `TMP_CHGT_CIBLE` avec les mêmes colonnes et types ;
   - appelle `SP_CHGT_PREPARER_FICHIER` pour chaque fichier ;
   - si un fichier est en erreur : les autres passent `ANNULE`, rien n'est écrit ;
   - en simulation : les fichiers valides passent `A_CHARGER`, rien n'est écrit ;
   - sinon : crée la table si besoin, puis `BEGIN`, `INSERT OVERWRITE` / `INSERT`, contrôle des comptes, `COMMIT`. En cas d'échec : `ROLLBACK` et suppression de la table si elle vient d'être créée.
5. Supprime les tables temporaires et les CSV convertis, écrit le bilan et rend le JSON.
6. Si `P_ERREUR_SI_KO = TRUE` et que l'appel est `PARTIEL` ou `ECHEC`, lève l'exception `-20001` pour faire échouer la tâche Airflow. Les logs sont déjà écrits.

### 4.2 `SP_CHGT_PREPARER_FICHIER`

1. Détermine le format (`.xlsx`/`.xlsm` = XLSX ; `.xls` refusé avec `FORMAT_NON_SUPPORTE`).
2. XLSX : appelle la conversion, qui écrit un CSV dans le sous-dossier `_conversion_chgt/<id_execution>/` du stage où se trouve le fichier. Ce sous-dossier est supprimé à la fin de l'appel, même en cas d'erreur, et les fichiers qui s'y trouvent ne sont jamais chargés s'ils sont envoyés par erreur.
3. `COPY` du fichier **sans en-tête ignoré** dans une table brute `TMP_CHGT_BRUT` (numéro de ligne, nombre de champs, ligne vide, `C1..Cn` en texte). La largeur s'adapte au fichier jusqu'à 3 200 colonnes.
4. Lit l'en-tête à la ligne `LIGNE_ENTETE` (ou, sans en-tête, nomme les colonnes `COL_001...` selon le nombre de champs le plus fréquent).
5. Compare les colonnes du fichier à celles de la table (par nom si en-tête, par position sinon).
6. Contrôle toutes les valeurs en un seul passage : conversion de type, longueur, décimales, NULL interdits. Les lignes en défaut (et les lignes mal formées ou illisibles) sont écartées en avertissement ; le fichier est refusé si aucune ligne n'est valide ou si la part écartée dépasse `seuil_lignes_rejetees` (5 % par défaut).
7. Insère les lignes retenues, converties, dans `TMP_CHGT_CIBLE` (avec les colonnes techniques si la table existante en a) et vérifie que toutes les lignes retenues sont arrivées.
8. Écrit les anomalies et la ligne `LOG_CHARGEMENT_FICHIER` (`VALIDE` ou `ERREUR`).

### 4.3 Table absente

Table absente : la structure est celle du fichier :

- noms de colonnes : en-tête normalisé (`Date de naissance` → `DATE_DE_NAISSANCE`), ou `COL_001...` sans en-tête ;
- types : `VARCHAR` partout, ou avec `options.typage_creation = 'INFERE'` le plus petit type qui accepte **toutes** les valeurs : `NUMBER(38,0)`, `NUMBER(38,s)`, `DATE`, `TIMESTAMP_NTZ`, `BOOLEAN`, sinon `VARCHAR` ;
- **seulement les colonnes du fichier** : aucune colonne technique n'est ajoutée.

La table n'est créée qu'au moment de l'écriture finale, après les contrôles. Si l'écriture échoue, elle est supprimée.

### 4.4 Colonnes techniques

Une table créée par le mécanisme n'en a pas. Si une table **existante** a des colonnes `NOM_FICHIER`, `NUM_LIGNE_FICHIER`, `ID_EXECUTION` ou `DT_INSERT`, elles sont remplies automatiquement et ne sont pas attendues dans le fichier. `NOM_FICHIER` contient le nom du fichier sans chemin, comme en version 1. Ces quatre noms sont réservés : une colonne du fichier qui porte l'un d'eux n'est pas reprise dans une table créée. Le suivi des fichiers déjà chargés (`DEJA_CHARGE`) passe par `LOG_CHARGEMENT_FICHIER`, pas par ces colonnes.

## 5. Cas gérés

**Chargement partiel.** Une ligne en défaut (illisible, mauvais nombre de champs, valeur incompatible avec la colonne) est écartée et le reste du fichier est chargé : le fichier passe en `CHARGE_AVEC_AVERTISSEMENT`, et le `MESSAGE` de `LOG_CHARGEMENT_FICHIER` donne le nombre de lignes écartées et la raison (code, colonne, nombre de lignes, première ligne concernée). Le fichier est refusé si aucune ligne n'est valide, ou si la part de lignes écartées dépasse `options.seuil_lignes_rejetees` (5 % des lignes de données lues par défaut). Les problèmes de structure (colonne manquante, ordre changé) refusent toujours tout le fichier.

`LOG_CHARGEMENT_ERREUR` ne contient que des anomalies : niveau `ERREUR` (fichier refusé) ou `AVERTISSEMENT` (fichier chargé, à regarder). Les simples informations (table créée, structure définie) restent dans `LOG_CHARGEMENT_FICHIER`.

| Cas | Niveau | Code anomalie | Statut fichier |
| --- | --- | --- | --- |
| Fichier correct | | | `CHARGE` |
| Fichier correct avec avertissement | AVERTISSEMENT | (voir ci-dessous) | `CHARGE_AVEC_AVERTISSEMENT` |
| Aucune règle ne correspond | ERREUR | `FICHIER_NON_RECONNU` | `NON_RECONNU` |
| Plusieurs règles correspondent | ERREUR | `FICHIER_AMBIGU` | `AMBIGU` |
| Déjà chargé en APPEND | | | `DEJA_CHARGE` |
| Règle mal renseignée (nom de table, mode, séparateur, clé ou valeur d'`OPTIONS`) | ERREUR | `CONFIG_INVALIDE` | `ERREUR` |
| Extension `.xls` | ERREUR | `FORMAT_NON_SUPPORTE` | `ERREUR` |
| Conversion XLSX impossible (feuille absente, fichier abîmé) | ERREUR | `CONVERSION_XLSX` | `ERREUR` |
| Fichier illisible (encodage, fichier absent du stage) | ERREUR | `LECTURE_FICHIER` | `ERREUR` |
| Lignes illisibles par `COPY` | AVERTISSEMENT, lignes écartées | `LIGNES_REJETEES` | `CHARGE_AVEC_AVERTISSEMENT` |
| Plus de 3 200 colonnes | ERREUR | `TROP_DE_COLONNES` | `ERREUR` |
| En-tête attendu mais fichier trop court | ERREUR | `ENTETE_ABSENTE` | `ERREUR` |
| Aucune ligne de données | ERREUR (AVERTISSEMENT si accepté) | `FICHIER_VIDE` | `ERREUR` ou `CHARGE` |
| Lignes entièrement vides | AVERTISSEMENT | `LIGNES_VIDES` | lignes ignorées |
| Deux colonnes de même nom dans l'en-tête | ERREUR | `ENTETE_DOUBLON` | `ERREUR` |
| Colonne d'en-tête sans nom | ERREUR | `COLONNE_SANS_NOM` | `ERREUR` |
| Lignes avec un nombre de champs différent de l'en-tête | AVERTISSEMENT, lignes écartées | `LIGNES_MAL_FORMEES` | `CHARGE_AVEC_AVERTISSEMENT` |
| Colonne de la table absente du fichier | ERREUR | `COLONNE_MANQUANTE` | `ERREUR` |
| Colonne absente mais avec valeur par défaut ou auto-incrément | | | non bloquant, rien dans le log des anomalies |
| Colonne en plus dans le fichier | AVERTISSEMENT | `COLONNE_EN_PLUS` | chargé, colonne ignorée |
| Colonnes dans un autre ordre | ERREUR | `ORDRE_COLONNES_CHANGE` | `ERREUR` |
| Aucune colonne commune | ERREUR | `AUCUNE_COLONNE_COMMUNE` | `ERREUR` |
| Valeur non convertible dans le type de la colonne | AVERTISSEMENT, lignes écartées | `TYPE_INCOMPATIBLE` | `CHARGE_AVEC_AVERTISSEMENT` |
| Nombre avec plus de décimales que la colonne | AVERTISSEMENT, lignes écartées | `DECIMALES_EN_TROP` | `CHARGE_AVEC_AVERTISSEMENT` |
| Texte plus long que la colonne | AVERTISSEMENT, lignes écartées | `LONGUEUR_DEPASSEE` | `CHARGE_AVEC_AVERTISSEMENT` |
| Valeur vide dans une colonne NOT NULL | AVERTISSEMENT, lignes écartées | `VALEUR_NULLE_INTERDITE` | `CHARGE_AVEC_AVERTISSEMENT` |
| Toutes les lignes de données écartées | ERREUR | `TOUTES_LIGNES_ECARTEES` | `ERREUR` (la table n'est pas vidée) |
| Part de lignes écartées au-delà de `seuil_lignes_rejetees` (5 % par défaut) | ERREUR | `TROP_DE_LIGNES_ECARTEES` | `ERREUR` |
| Lignes perdues entre fichier, table temporaire et table finale | ERREUR | `ECART_LIGNES` | `ERREUR` |
| Table créée par le chargement | | | `CHARGE`, `TABLE_CREEE = TRUE` et « Table creee » dans le `MESSAGE` de `LOG_CHARGEMENT_FICHIER` |
| Échec de la création de la table | ERREUR | `CREATION_TABLE_ECHEC` | `ERREUR` |
| Échec de l'écriture finale | ERREUR | `INSERTION_ECHEC` | `ERREUR` |
| Autre fichier de la même table en erreur | | | `ANNULE` |
| Simulation | | | `A_CHARGER` ou `ERREUR` |
| Erreur imprévue | ERREUR | `ERREUR_TECHNIQUE` | `ERREUR` |

Chaque anomalie de données indique la colonne, le nombre de lignes concernées, le numéro de la première ligne dans le fichier et un exemple de valeur.

## 6. Statuts

**Fichier** (`LOG_CHARGEMENT_FICHIER.STATUT`) : `EN_COURS`, `VALIDE` (contrôlé, en attente d'écriture), `A_CHARGER` (simulation), `CHARGE`, `CHARGE_AVEC_AVERTISSEMENT`, `ERREUR`, `ANNULE`, `NON_RECONNU`, `AMBIGU`, `DEJA_CHARGE`.

**Exécution** (`V_CHARGEMENT_EXECUTION.STATUT`, et `statut` du JSON rendu) : `EN_COURS`, `SIMULATION_OK`, `SIMULATION_KO`, `SUCCES`, `SUCCES_AVEC_AVERTISSEMENTS`, `PARTIEL` (au moins une table chargée et au moins un fichier en erreur), `ECHEC` ; `AUCUN_FICHIER` seulement dans le JSON.

Il n'y a plus de table de log par appel : `V_CHARGEMENT_EXECUTION` recalcule le bilan de chaque appel à partir de `LOG_CHARGEMENT_FICHIER`. Ce qui n'est plus gardé :

- les informations d'appel : utilisateur, rôle, entrepôt, paramètres reçus (liste des fichiers, `P_DRY_RUN`, `P_FORCER`...) ; l'historique des requêtes Snowflake (`QUERY_HISTORY`) reste la source pour les retrouver ;
- la trace d'un appel qui échoue avant le premier fichier (liste illisible, erreur technique au départ) : aucune ligne n'est écrite, l'erreur n'est visible que côté Airflow ;
- les appels sans aucun fichier (`AUCUN_FICHIER`) : ils n'apparaissent pas dans la vue (le JSON rendu à Airflow garde ce statut).

La vue suit les mêmes règles que le statut rendu à Airflow : un fichier `VALIDE` (contrôlé, pas encore écrit) compte comme `EN_COURS` ; la simulation se lit dans la colonne `MODE_SIMULATION` de `LOG_CHARGEMENT_FICHIER`, donc une simulation entièrement refusée ressort `SIMULATION_KO` ; après une erreur imprévue, `SP_CHARGER_FICHIERS` passe en `ERREUR` les fichiers de l'appel encore `EN_COURS` ou `VALIDE`, avec le message de l'erreur, avant de relancer l'erreur.


**Comptes de lignes** dans `LOG_CHARGEMENT_FICHIER` : `NB_LIGNES_FICHIER` (lignes de données lues), `NB_LIGNES_VIDES`, `NB_LIGNES_REJETEES`, `NB_LIGNES_TABLE_TEMPORAIRE`, `NB_LIGNES_TABLE_FINALE`, `ECART_LIGNES`.

## 7. JSON rendu

```json
{
  "id_execution": "…", "run_id": "…",
  "statut": "SUCCES_AVEC_AVERTISSEMENTS", "simulation": false,
  "nb_fichiers_recus": 3, "nb_fichiers_charges": 2, "nb_fichiers_deja_charges": 0,
  "nb_fichiers_en_erreur": 1, "nb_fichiers_annules": 0, "nb_fichiers_non_reconnus": 0,
  "nb_fichiers_ambigus": 0, "nb_avertissements": 1, "nb_lignes_chargees": 1520
}
```

Le détail par fichier est dans `LOG_CHARGEMENT_FICHIER` (filtrer sur `ID_EXECUTION`).

## 8. Droits nécessaires

La procédure s'exécute avec les droits de l'appelant (`EXECUTE AS CALLER`). Le rôle qui l'appelle a besoin de :

- `USAGE` sur la base `BD_LEGACY_SDD_C3` et le schéma `ED_UPLOADS`, et sur les procédures et fonctions ; base courante de la session = `BD_LEGACY_SDD_C3` ;
- `SELECT`, `INSERT`, `UPDATE` sur les trois tables `META_CHARGEMENT_FICHIER`, `LOG_CHARGEMENT_FICHIER`, `LOG_CHARGEMENT_ERREUR`, et `SELECT` sur la vue `V_CHARGEMENT_EXECUTION` ;
- `USAGE` (stage externe) ou `READ` (stage interne) sur les stages de dépôt ;
- pour les XLSX : `WRITE` en plus sur le stage où arrive le fichier, car le CSV converti y est écrit temporairement. Un stage externe en lecture seule ne convient pas pour les XLSX : la conversion échoue (`CONVERSION_XLSX`). Les CSV, eux, se chargent depuis n'importe quel stage lisible ;
- `CREATE TEMPORARY TABLE` (inclus dans `CREATE TABLE`) sur `ED_UPLOADS` ;
- `SELECT` et `INSERT` sur chaque table finale, et `CREATE TABLE` sur les schémas cibles si la création automatique est utilisée ;
- l'usage des packages Anaconda (`openpyxl`) pour la procédure Python.

Pas besoin d'être propriétaire des tables finales : il n'y a plus de `SWAP`.

## 9. Kit de test

Aucun stage n'est créé : en haut des deux scripts, `SET STAGE_TEST` reçoit le nom complet de ton stage existant (interne, accessible en écriture). Les tests ne touchent que son sous-dossier `tests_chargement/` et les règles nommées `TEST ...`.

1. `tests/01_deposer_fichiers.sql` vide `tests_chargement/` puis y dépose 26 fichiers d'exemple (générés par `tests/generer_jeu_de_test.py`, déjà présents dans `tests/fichiers/`).
2. `tests/02_executer_tests.sql` crée les tables et règles de test (`TEST_CHGT_*`), lance les 25 cas et affiche :
   - un tableau attendu / obtenu avec une colonne `RESULTAT` (`OK` ou `KO`) ;
   - le contenu des tables de test ;
   - les anomalies et les exécutions.

| N° | Fichier | Cas | Attendu |
| --- | --- | --- | --- |
| 01 | `clients_01_ok.csv` | Fichier correct | `CHARGE` |
| 02 | `clients_02_colonne_manquante.csv` | Colonne de la table absente du fichier | `ERREUR`, `COLONNE_MANQUANTE` |
| 03 | `clients_03_colonne_en_plus.csv` | Colonne en plus | `CHARGE_AVEC_AVERTISSEMENT`, `COLONNE_EN_PLUS` |
| 04 | `clients_04_ordre_change.csv` | Colonnes dans un autre ordre | `ERREUR`, `ORDRE_COLONNES_CHANGE` |
| 05 | `clients_05_type_change.csv` | Valeurs incompatibles avec le type, sur toutes les lignes | `ERREUR`, `TYPE_INCOMPATIBLE` + `TOUTES_LIGNES_ECARTEES` |
| 06 | `clients_06_vide.csv` | En-tête seul | `ERREUR`, `FICHIER_VIDE` |
| 07 | `clients_07_valeur_nulle.csv` | Vide dans une colonne NOT NULL sur 1 ligne sur 2 | `CHARGE_AVEC_AVERTISSEMENT`, `VALEUR_NULLE_INTERDITE` (1 ligne chargée) |
| 08 | `clients_08_lignes_mal_formees.csv` | 2 lignes sur 3 écartées (67 %), au-delà du seuil de 50 % de la règle de test | `ERREUR`, `TROP_DE_LIGNES_ECARTEES` |
| 09 | `clients_09_longueur.csv` | Texte plus long que la colonne, sur toutes les lignes | `ERREUR`, `LONGUEUR_DEPASSEE` + `TOUTES_LIGNES_ECARTEES` |
| 10 | `clients_10_decimales.csv` | Plus de décimales que la colonne, sur toutes les lignes | `ERREUR`, `DECIMALES_EN_TROP` + `TOUTES_LIGNES_ECARTEES` |
| 11 | `clients_11_entete_libre_ligne_vide.csv` | En-tête avec accents, espaces, BOM, et lignes vides | `CHARGE_AVEC_AVERTISSEMENT`, `LIGNES_VIDES` |
| 12 | `clients_12a_ok.csv` + `clients_12b_ko.csv` | Même table, un fichier bon et un mauvais | `ANNULE` + `ERREUR` |
| 13 | `produits_13_table_absente.csv` | Table absente, types déduits | `CHARGE`, `TABLE_CREEE` |
| 14 | `ventes_14_xlsx_avec_titre.xlsx` | XLSX avec titre avant l'en-tête | `CHARGE`, `TABLE_CREEE` |
| 15 | `ventes_15_feuille_absente.xlsx` | Feuille demandée absente | `ERREUR`, `CONVERSION_XLSX` |
| 16 | `stock_16_sans_entete.csv` | Sans en-tête, par position, chemin relatif | `CHARGE` |
| 17 | `mouvements_17_append.csv` | APPEND appelé deux fois | `CHARGE` puis `DEJA_CHARGE` |
| 18 | `inconnu_18.txt` | Aucune règle | `NON_RECONNU` |
| 19 | `clients_19_simulation.csv` | Simulation | `A_CHARGER`, table inchangée |
| 20 | `config_20_cle_inconnue.csv` | Clé `OPTIONS` mal orthographiée | `ERREUR`, `CONFIG_INVALIDE` |
| 21 | `commandes_21_partiel_sous_seuil.csv` | 1 ligne en défaut sur 40 (2,5 %), seuil par défaut | `CHARGE_AVEC_AVERTISSEMENT`, `TYPE_INCOMPATIBLE` (39 lignes chargées) |
| 22 | `commandes_22_seuil_depasse.csv` | 2 lignes en défaut sur 20 (10 %) | `ERREUR`, `TROP_DE_LIGNES_ECARTEES` |
| 23 | `commandes_23_ligne_illisible.csv` | 1 ligne illisible par `COPY` sur 40 | `CHARGE_AVEC_AVERTISSEMENT`, `LIGNES_REJETEES` |
| 24 | `commandes_24_plusieurs_defauts.csv` | 3 lignes en défaut sur 100 (texte trop long, ID vide, champ en trop) | `CHARGE_AVEC_AVERTISSEMENT` (97 lignes chargées) |
| 25 | `doublon_25_ambigu.csv` | Deux règles correspondent | `AMBIGU`, `FICHIER_AMBIGU` |

Le résultat attendu de chaque cas (statut, codes, début du `MESSAGE`) est détaillé dans [`tests/CAS_DE_TEST.md`](../tests/CAS_DE_TEST.md).

En fin de script, un appel commenté vérifie le comportement Airflow : avec `P_ERREUR_SI_KO = TRUE`, il doit lever l'erreur `-20001` après avoir tout journalisé.

## 10. Migration depuis la version 1

`sql/06_migration_v1.sql` :

- reprend les règles de `META_TABLE_FICHIER` (`TRUNCATE`/`FULL` → `OVERWRITE`, `SKIP_HEADER` → `LIGNE_ENTETE`, `SCHEMA_BD` + `NOM_TABLE` → `TABLE_CIBLE`) ;
- reprend l'historique `LOG_FICHIER` des fichiers chargés, pour que la détection `DEJA_CHARGE` continue de fonctionner ;
- ne supprime pas les anciennes tables.

À relire après migration : les règles où `SKIP_HEADER > 1` (titre au-dessus de l'en-tête ou plusieurs en-têtes) et `NULL_IF`.

## 11. Reprise depuis l'ancien emplacement (schéma BSPOC)

`sql/00_reprise_depuis_bspoc.sql`, à lancer une fois **avant** `sql/01`, si une version précédente tourne dans `BSPOC` :

- crée `META_CHARGEMENT_FICHIER` dans `ED_UPLOADS` et recopie les règles avec les mêmes `ID_REGLE` : conversion si `BSPOC` a la V2 (32 colonnes), copie si elle a déjà les 12 colonnes (la requête 0 dit laquelle lancer) ;
- en V2, ne met dans `OPTIONS` que les réglages différents de la valeur par défaut, et liste les règles qui utilisaient un réglage devenu fixe ;
- les règles reprises gardent leur schéma en clair (`BSPOC.CLIENT`) : les données continuent d'aller au même endroit ; seule une `TABLE_CIBLE` sans schéma va dans `ED_UPLOADS` ;
- recopie l'historique `LOG_CHARGEMENT_FICHIER` par `CLONE`, pour que `DEJA_CHARGE` (mode `APPEND`) continue de fonctionner ; l'historique des anomalies reste lisible dans `BSPOC` ;
- **ne supprime rien dans `BSPOC`** : les commandes de nettoyage sont en commentaire en fin de script.

Après déploiement, l'appel Airflow devient `ED_UPLOADS.SP_CHARGER_FICHIERS` (base courante `BD_LEGACY_SDD_C3`).

## 12. Détection automatique : `SP_CHARGER_NOUVEAUX_FICHIERS` (appelée par le DAG Airflow)

Le DAG ne fait qu'un `CALL` (aucun SQL dans le DAG) ; la détection, le chargement et l'archivage sont dans Snowflake (`sql/08_procedure_sp_charger_nouveaux_fichiers.sql`). `SP_CHARGER_FICHIERS` n'est pas modifiée.

```sql
CALL ED_UPLOADS.SP_CHARGER_NOUVEAUX_FICHIERS(
    'BD_LEGACY_SDD_C3.ED_UPLOADS.<STAGE>',  -- P_STAGE : stage (sans @), ou stage/dossier
    FALSE,   -- P_DRY_RUN      : TRUE = simulation, rien n'est écrit ni déplacé
    TRUE,    -- P_ERREUR_SI_KO : exception si un fichier reste en erreur (la tâche Airflow échoue)
    FALSE);  -- P_FORCER       : TRUE = charge tous les fichiers présents, même déjà chargés
```

### 12.1 Organisation du stage

| Emplacement | Contenu |
| --- | --- |
| `@STAGE/` (racine) | Fichiers déposés par la source. Un fichier en erreur y **reste**, il est repris au passage suivant |
| `@STAGE/archives/AAAAMMJJ/<id_execution>/` | Fichiers chargés avec succès (le sous-dossier daté évite d'écraser un fichier du même nom chargé un autre jour) |
| `@STAGE/_conversion_chgt/` | CSV temporaires des XLSX (existant, ignoré) |

Les autres sous-dossiers sont lus aussi : c'est la règle (`PATTERN_FICHIER`) qui décide. Avec `P_STAGE = 'BD.SCHEMA.STAGE/dossier'`, seul `dossier/` est lu et les archives vont dans `dossier/archives/`. Les `PATTERN_FICHIER` restent relatifs à la racine du stage : un fichier `@STAGE/clients_20261225.csv` est reconnu par `clients_[0-9]{8}[.]csv` (dans `sql/07`, `SET DOSSIER_EDLM = ''`).

### 12.2 Décision pour chaque fichier

Seuls les fichiers qui correspondent à au moins une règle active du stage sont traités ; les autres ne sont pas touchés (ils sont comptés dans `nb_fichiers_sans_regle`, avec les 20 premiers noms dans `fichiers_sans_regle`). Puis, d'après `LOG_CHARGEMENT_FICHIER` (appels réels, hors simulation) :

| Situation du fichier | Décision |
| --- | --- |
| Jamais chargé avec succès | chargé |
| Dernier état `ERREUR`, `NON_RECONNU`, `AMBIGU` ou `ANNULE` | chargé de nouveau |
| Déjà chargé, mais redéposé depuis (date de dépôt donnée par `LIST` après le début du dernier chargement réussi) | chargé : nouvelle version du fichier, même nom (mode `APPEND` compris) |
| Déjà chargé et pas redéposé : seul le déplacement avait échoué | **pas rechargé**, seulement archivé |

Les fichiers à charger partent en un seul appel à `SP_CHARGER_FICHIERS` (avec `P_FORCER = TRUE`, puisque la détection a déjà écarté les fichiers déjà chargés). Toutes les règles de `SP_CHARGER_FICHIERS` s'appliquent : tout ou rien par table, table finale inchangée en cas d'erreur.

### 12.3 Forçage (`P_FORCER = TRUE`)

Tous les fichiers présents qui ont une règle sont chargés, sans regarder les logs : la ligne 4 du tableau 12.2 ne s'applique plus, un fichier déjà chargé est rechargé (puis archivé). Dans le DAG : lancement manuel avec `{"forcer": true}`. Le reste ne change pas, en particulier le tout ou rien par table : un fichier valide dont la table a un autre fichier en erreur reste `ANNULE` à la racine, et il est chargé dès que le fichier en erreur est corrigé ou retiré.

### 12.4 Archivage

Après le chargement seulement, chaque fichier `CHARGE` ou `CHARGE_AVEC_AVERTISSEMENT` est copié dans `archives/AAAAMMJJ/<id_execution>/` (`COPY FILES`), puis supprimé de la racine (`REMOVE`). Le chemin d'archive est noté dans `LOG_CHARGEMENT_FICHIER.CHEMIN_RANGEMENT` ; en cas d'échec, la colonne commence par `ECHEC DEPLACEMENT` et donne la raison. La table finale est déjà chargée : au passage suivant, le fichier est seulement archivé (ligne 4 du tableau 12.2). `REMOVE` supprime tout ce qui commence par le chemin donné : si un autre fichier du stage commence pareil (`clients.csv` et `clients.csv.old`), la suppression passe par une expression exacte (`FN_CHGT_REGEX_EXACTE`) ; dans tous les cas, la procédure vérifie qu'un seul fichier a été supprimé. Rien n'est déplacé en simulation.

### 12.5 Statut et exceptions

`statut` du JSON : `AUCUN_FICHIER` (rien à faire, pas une erreur), `SUCCES`, `SUCCES_AVEC_AVERTISSEMENTS` (avertissements de chargement ou déplacement en échec), `PARTIEL`, `ECHEC`, `SIMULATION_OK`, `SIMULATION_KO`. Il est calculé sur l'état final de chaque fichier. Avec `P_ERREUR_SI_KO = TRUE`, hors simulation : exception `-20001` si un fichier reste en erreur (`PARTIEL`, `ECHEC`), sinon `-20004` si un déplacement a échoué. `-20003` : `P_STAGE` mal formé ; `-20005` : stage introuvable.

```json
{
  "statut": "PARTIEL", "simulation": false, "forcer": false, "stage": "BD_LEGACY_SDD_C3.ED_UPLOADS.STG", "dossier": "",
  "id_execution": "…",
  "nb_fichiers_stage": 4, "nb_fichiers_sans_regle": 1, "fichiers_sans_regle": ["lisez_moi.txt"],
  "nb_fichiers_a_charger": 3, "nb_fichiers_charges": 2, "nb_fichiers_en_erreur": 1, "nb_fichiers_annules": 0,
  "nb_fichiers_a_archiver_seulement": 0, "nb_fichiers_archives": 2, "nb_deplacements_ko": 0,
  "nb_avertissements": 0, "nb_lignes_chargees": 120,
  "chargement": { "…JSON de SP_CHARGER_FICHIERS…" }
}
```

### 12.6 Droits et limites

- Droits en plus de la section 8 : `READ` et `WRITE` sur le stage (interne), ou `USAGE` sur un stage externe autorisé en écriture, pour `LIST`, `COPY FILES` et `REMOVE` ; `SHOW STAGES` sur le schéma du stage.
- Un fichier est jugé « redéposé » d'après la date de dernière modification que donne `LIST` (à la seconde). Ne pas redéposer un fichier pendant un passage : la version déposée entre la lecture et le `REMOVE` serait archivée sans être chargée.
- Un fichier sans règle n'est jamais chargé ni déplacé, et ne fait pas échouer le DAG. Un fichier qui correspond à deux règles (`AMBIGU`) est en erreur à chaque passage tant que les règles ne sont pas corrigées.
- Les règles `TEST ...` des kits de test laissées actives sur le même stage feraient charger les fichiers de test par le DAG. `tests/03` supprime les siennes ; après `tests/02`, lancer `DELETE FROM ED_UPLOADS.META_CHARGEMENT_FICHIER WHERE COMMENTAIRE LIKE 'TEST %';` ou tester sur un autre stage.
- Choix non retenus pour les fichiers en erreur (non codés) : les déplacer dans un dossier `erreur/` (il faudrait les y reprendre à la main), ou ne les reprendre que s'ils sont redéposés (moins de lignes dans les logs, mais une correction de règle ne suffit plus à les recharger).

## 13. Limites connues

- Un fichier sans en-tête dont les lignes de données se terminent par un séparateur est vu comme ayant une colonne de plus sur certaines lignes : `LIGNES_MAL_FORMEES`.
- `NB_LIGNES_TABLE_FINALE` d'un fichier est le nombre de ses lignes en table temporaire ; le contrôle exact des lignes écrites se fait sur la table entière (somme des fichiers).
- En mode `OVERWRITE` avec plusieurs fichiers pour la même table dans un appel, la table finale contient l'union de ces fichiers.
- Les formats `.xls` (Excel 97-2003) ne sont pas lus : à convertir en `.xlsx` en amont.
- Les formules XLSX sont lues par leur dernière valeur enregistrée dans le fichier.
- XLSX sur un stage externe ou en lecture seule : non pris en charge, car le CSV converti est écrit dans le stage source.
- Si une règle réelle a un pattern très large sur le stage de test (par exemple `.*[.]csv`), les fichiers de `tests_chargement/` correspondent aussi à cette règle et ressortent `AMBIGU` : utiliser des patterns précis, ou un stage sans règle trop large.
- Si Airflow liste le stage pendant un appel, il peut voir les CSV de `_conversion_chgt/` : la procédure les ignore, mais il vaut mieux les exclure côté Airflow.

## 14. Points à valider en test

Le SQL a été relu et analysé syntaxiquement (analyseur sqlglot, dialecte Snowflake, y compris les requêtes dynamiques reconstruites), et la conversion XLSX a été testée en Python hors Snowflake. Il n'a pas encore été exécuté sur Snowflake. Points à surveiller au premier passage du kit de test :

- `FOR ... IN <resultset>` et `EXECUTE IMMEDIATE ... USING` dans la procédure principale ;
- `CALL` d'une procédure avec variables liées, puis lecture du retour par `RESULT_SCAN(LAST_QUERY_ID())` ;
- transactions explicites (`BEGIN TRANSACTION` / `COMMIT` / `ROLLBACK`) dans une procédure aux droits de l'appelant ;
- tables `TEMPORARY` partagées entre procédures imbriquées (même session) ;
- `get_stream` / `put_stream` dans la procédure Python et dans la procédure anonyme du kit de test ;
- `METADATA$FILE_ROW_NUMBER` et lignes entièrement vides dans `COPY` ;
- `NULL_IF = ()` et `EMPTY_FIELD_AS_NULL = FALSE` ;
- `MODE()`, `LISTAGG ... OVER` ;
- `REMOVE` dans une procédure, sur le sous-dossier `_conversion_chgt/` du stage source ;
- `EXECUTE IMMEDIATE $variable` et appel de procédure anonyme avec argument dans `tests/01`.
- `SP_CHARGER_NOUVEAUX_FICHIERS` (`tests/03`) : lecture de `SHOW STAGES` et de `LIST` par `RESULT_SCAN(LAST_QUERY_ID())`, format de `last_modified` (`Wed, 25 Dec 2026 10:00:00 GMT`), `CALL` avec une variable `ARRAY`, `COPY FILES` d'un dossier à l'autre du même stage, `REMOVE '@stage/chemin'` et `REMOVE ... PATTERN`, booléens passés en texte (`'true'`) par le DAG.
- fichiers avec BOM UTF-8 et en-tête contenant un séparateur entre guillemets.
- lecture de `OPTIONS` (`OBJECT_AGG` sur `FLATTEN`, clés mises en minuscules) et liste des problèmes de règle (`CONFIG_INVALIDE`, test 20) ;
- insertion des `ID_REGLE` repris dans la colonne `AUTOINCREMENT` par `sql/00_reprise_depuis_bspoc.sql`, et `CLONE` de `LOG_CHARGEMENT_FICHIER` ;
- résolution des noms `ED_UPLOADS.xxx` dans les procédures avec la base courante de la session Airflow.
