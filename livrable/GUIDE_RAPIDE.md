# Guide rapide : chargement de fichiers dans ED_UPLOADS

Tout le code est dans un seul fichier : [`ED_UPLOADS_SCRIPT_COMPLET.sql`](ED_UPLOADS_SCRIPT_COMPLET.sql). Le schéma du flux est dans [`ARCHITECTURE.md`](ARCHITECTURE.md).

## 1. Installer

1. Ouvrir `ED_UPLOADS_SCRIPT_COMPLET.sql` dans Snowsight et faire **Run All**. Le script commence par `USE DATABASE BD_LEGACY_SDD_C3; USE SCHEMA ED_UPLOADS;`.
2. Le script peut être relancé sans risque : les tables sont en `CREATE ... IF NOT EXISTS`, le reste en `CREATE OR REPLACE`.
3. La session qui lance la procédure (Airflow ou Snowsight) doit avoir `BD_LEGACY_SDD_C3` comme base courante.

## 2. Objets créés

| Objet | Type | Rôle |
| --- | --- | --- |
| `META_CHARGEMENT_FICHIER` | table | Les règles. Une ligne dit quels fichiers vont dans quelle table, et comment les lire. |
| `LOG_CHARGEMENT_FICHIER` | table | Une ligne par fichier et par appel : statut, lignes du fichier, lignes chargées, message. |
| `LOG_CHARGEMENT_ERREUR` | table | Une ligne par anomalie (ERREUR ou AVERTISSEMENT) : code, colonne, nombre de lignes, 1re ligne, exemple de valeur. |
| `V_CHARGEMENT_EXECUTION` | vue | Une ligne par appel, avec son bilan (statut, nombre de fichiers chargés ou en erreur, lignes, durée). |
| `SP_CHARGER_FICHIERS` | procédure | Le point d'entrée, appelé par Airflow. Elle orchestre tout l'appel. |
| `SP_CHGT_PREPARER_FICHIER` | procédure | Lit et contrôle un fichier, puis remplit la table temporaire. |
| `SP_CHGT_CONVERTIR_XLSX_EN_CSV` | procédure Python | Convertit une feuille XLSX en CSV. |
| `SP_CHGT_NETTOYER_CONVERSIONS` | procédure | Supprime les CSV temporaires issus des XLSX en fin d'appel. |
| `FN_CHGT_NORMALISER_NOM` | fonction | Normalise un nom de colonne : majuscules, sans accents, `_` à la place des caractères spéciaux. |
| `FN_CHGT_LITTERAL` | fonction | Échappe un texte pour le SQL dynamique. |
| `FN_CHGT_TYPE_SQL` | fonction | Rend le type complet d'une colonne, par exemple `NUMBER(10,2)` ou `VARCHAR(50)`. |
| `FN_CHGT_MAINTENANT` | fonction | Heure de Paris, utilisée pour toutes les dates des logs. |

## 3. Étapes du traitement

1. **Règle :** chaque fichier reçu est rapproché d'une règle par `NOM_STAGE` et `PATTERN_FICHIER`. Sans règle, le fichier est `NON_RECONNU`. Avec plusieurs règles, il est `AMBIGU`. Un fichier déjà chargé en APPEND est `DEJA_CHARGE`.
2. **XLSX :** le fichier est converti en CSV.
3. **Lecture :** `COPY` du fichier dans une table temporaire brute, tout en texte.
4. **Structure :** comparaison entre l'en-tête et les colonnes de la table.
   - Colonne manquante ou ordre changé : **erreur**, le fichier est refusé.
   - Colonne en plus : elle est ignorée, avec un **avertissement**.
   - Table absente : elle est créée avec les colonnes du fichier.
5. **Données :** chaque valeur est contrôlée (type, longueur, décimales, vide en NOT NULL).
   - Une ligne en défaut, illisible ou au mauvais nombre de champs est **écartée**, et le reste est chargé avec un avertissement.
   - Le fichier est refusé si aucune ligne n'est valide, ou si plus de **5 %** des lignes sont écartées.
6. **Table temporaire :** les lignes retenues sont chargées dans une table temporaire typée comme la table finale.
7. **Écriture finale :** `INSERT OVERWRITE`, ou `INSERT` en APPEND, dans une transaction, avec un contrôle du nombre de lignes avant le `COMMIT`.
   - En cas d'échec, la table finale est **inchangée**.
   - Si un fichier d'une table est en erreur, les autres fichiers de cette table passent `ANNULE`.
8. **Logs et nettoyage :** les logs sont écrits, les tables temporaires et les CSV convertis sont supprimés, et la procédure rend un JSON.

## 4. Ajouter un fichier : déclarer une règle

Il suffit de 3 colonnes obligatoires :

```sql
INSERT INTO ED_UPLOADS.META_CHARGEMENT_FICHIER (NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE)
VALUES ('BD_LEGACY_SDD_C3.ED_UPLOADS.STG_TEST', 'EXPORT_CONCENTRATEUR_PRIORITE_[0-9]{6}[.]xlsx', 'TEST_CONCENTRATEUR_PRIORITE');
```

| Colonne | Défaut | Rôle |
| --- | --- | --- |
| `NOM_STAGE` | obligatoire | Stage `BASE.SCHEMA.STAGE`, sans `@`. |
| `PATTERN_FICHIER` | obligatoire | Expression régulière sur le chemin du fichier dans le stage. |
| `TABLE_CIBLE` | obligatoire | `TABLE`, `SCHEMA.TABLE` ou `BASE.SCHEMA.TABLE`. Le schéma par défaut est ED_UPLOADS. |
| `SEPARATEUR` | `;` | Séparateur de champs (`TAB` pour une tabulation). |
| `LIGNE_ENTETE` | `1` | Ligne de l'en-tête : `3` = 2 lignes de titre avant, `0` = pas d'en-tête. |
| `MODE_CHARGEMENT` | `OVERWRITE` | `OVERWRITE` remplace la table, `APPEND` ajoute. |
| `FEUILLE_XLSX` | 1re feuille | Feuille à lire. |
| `OPTIONS` | aucun | Réglages rares, en JSON (voir ci-dessous). |
| `ACTIF` | `TRUE` | `FALSE` pour désactiver la règle. |

Options utiles dans `OPTIONS`. Snowflake refuse `PARSE_JSON` dans `VALUES`, d'où `INSERT ... SELECT` :

```sql
INSERT INTO ED_UPLOADS.META_CHARGEMENT_FICHIER (NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE, OPTIONS)
SELECT 'BD_LEGACY_SDD_C3.ED_UPLOADS.STG_TEST', 'ecritures_.*[.]csv', 'ECRITURE',
       PARSE_JSON('{"encodage": "WINDOWS1252", "separateur_decimal": ",", "format_date": "DD/MM/YYYY", "seuil_lignes_rejetees": 2}');
```

| Clé | Défaut | Rôle |
| --- | --- | --- |
| `seuil_lignes_rejetees` | `5` | Pourcentage maximum de lignes écartées. Au-delà, le fichier est refusé. |
| `encodage` | `UTF8` | `WINDOWS1252`, `ISO-8859-1`... |
| `separateur_decimal` | `.` | `.` ou `,` |
| `format_date` / `format_timestamp` | `AUTO` | Par exemple `DD/MM/YYYY`. |
| `valeurs_null` | aucune | Valeurs lues comme NULL, séparées par `|` (ex. `NULL|N/A`). |
| `typage_creation` | `VARCHAR` | Table créée : tout en VARCHAR, ou `INFERE` pour déduire les types. |
| `accepter_fichier_vide` | `false` | `true` pour accepter un fichier sans données. |
| `delimiteur_texte`, `supprimer_espaces`, `lignes_a_ignorer`, `format` | | Cas rares. |

Une clé mal orthographiée donne une erreur `CONFIG_INVALIDE`.

## 5. Lancer

```sql
CALL ED_UPLOADS.SP_CHARGER_FICHIERS(
    ARRAY_CONSTRUCT('@BD_LEGACY_SDD_C3.ED_UPLOADS.STG_TEST/EXPORT_CONCENTRATEUR_PRIORITE_202611.xlsx'),
    NULL,    -- P_STAGE : stage par défaut si les chemins sont relatifs
    FALSE,   -- P_DRY_RUN : TRUE = simulation, tous les contrôles sans rien écrire en table finale
    TRUE,    -- P_ERREUR_SI_KO : TRUE = exception -20001 si un fichier est en erreur (la tâche Airflow échoue)
    FALSE);  -- P_FORCER : TRUE = recharger un fichier déjà chargé en APPEND
```

- **Simulation :** `CALL ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY_CONSTRUCT('@.../fichier.csv'), NULL, TRUE);`
- **Depuis Airflow :** la liste peut arriver en JSON, par exemple `PARSE_JSON('["@stage/f1.csv", "@stage/f2.xlsx"]')::ARRAY`.
- **Retour :** un JSON avec `id_execution`, `statut`, `nb_fichiers_charges`, `nb_fichiers_en_erreur`, `nb_lignes_chargees`...

### Automatiquement (Airflow)

Le DAG `DAG_SNO_LEGACY_EDLM_ED_UPLOADS_CHARGEMENT_FICHIERS_BIE_15min_c3` appelle toutes les 15 minutes :

```sql
CALL ED_UPLOADS.SP_CHARGER_NOUVEAUX_FICHIERS('BD_LEGACY_SDD_C3.ED_UPLOADS.<STAGE>', FALSE, TRUE, FALSE);
```

Déposer les fichiers à la racine du stage. Chargé avec succès = déplacé dans `archives/AAAAMMJJ/<id_execution>/` ; en erreur = reste à la racine, retraité au passage suivant (corriger la règle ou redéposer le fichier corrigé). Pour forcer le chargement de tous les fichiers présents, même déjà chargés : `P_FORCER = TRUE` (dans le DAG : lancement manuel avec `{"forcer": true}`). Le chemin d'archive de chaque fichier est dans `LOG_CHARGEMENT_FICHIER.CHEMIN_RANGEMENT`.

## 6. Lire les logs

```sql
-- Bilan des derniers appels
SELECT * FROM ED_UPLOADS.V_CHARGEMENT_EXECUTION ORDER BY DT_DEBUT DESC LIMIT 20;

-- Détail par fichier d'un appel (statut, lignes lues, chargées, écartées, message)
SELECT NOM_FICHIER, TABLE_CIBLE, STATUT, NB_LIGNES_FICHIER, NB_LIGNES_TABLE_FINALE, ECART_LIGNES, MESSAGE
  FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER WHERE ID_EXECUTION = '<id_execution>';

-- Anomalies de l'appel
SELECT NOM_FICHIER, NIVEAU, CODE_ANOMALIE, COLONNE, NB_LIGNES, NUMERO_LIGNE, EXEMPLE_VALEUR, MESSAGE
  FROM ED_UPLOADS.LOG_CHARGEMENT_ERREUR WHERE ID_EXECUTION = '<id_execution>';
```

- **Statuts d'un fichier :** `CHARGE`, `CHARGE_AVEC_AVERTISSEMENT` (chargé, à regarder : le `MESSAGE` donne les lignes écartées et la raison), `ERREUR`, `ANNULE`, `NON_RECONNU`, `AMBIGU`, `DEJA_CHARGE`, `A_CHARGER` (simulation).
- **Statuts d'un appel :** `SUCCES`, `SUCCES_AVEC_AVERTISSEMENTS`, `PARTIEL`, `ECHEC`, `SIMULATION_OK`, `SIMULATION_KO`.

La documentation complète, avec tous les codes d'anomalie, est dans [`docs/MECANISME.md`](../docs/MECANISME.md).
