# Architecture : chargement de fichiers dans ED_UPLOADS

Tous les objets sont dans `BD_LEGACY_SDD_C3.ED_UPLOADS`. Le DAG Airflow appelle une seule procédure, `SP_CHARGER_NOUVEAUX_FICHIERS` : elle liste la racine du stage, garde les fichiers à charger d'après les règles et les logs, appelle `SP_CHARGER_FICHIERS` avec leur liste, puis déplace les fichiers chargés dans `archives/AAAAMMJJ/<id_execution>/` (les fichiers en erreur restent à la racine). `SP_CHARGER_FICHIERS` peut aussi être appelée directement avec une liste de fichiers.

## Flux

```mermaid
flowchart TD
    D[DAG Airflow, 15 min] -->|"CALL SP_CHARGER_NOUVEAUX_FICHIERS(stage)"| NF[SP_CHARGER_NOUVEAUX_FICHIERS<br/>LIST du stage + logs]
    NF -->|"liste des fichiers à charger"| P[SP_CHARGER_FICHIERS]
    NF -->|"après chargement : COPY FILES + REMOVE"| AR[(Stage archives/AAAAMMJJ/id_execution/)]
    A[Appel direct] -->|"CALL SP_CHARGER_FICHIERS(liste de fichiers)"| P
    META[(META_CHARGEMENT_FICHIER<br/>règles)] -->|règle de chaque fichier| P
    S[(Stage<br/>fichiers CSV / XLSX)] --> PREP

    P -->|pour chaque fichier| PREP[SP_CHGT_PREPARER_FICHIER]
    PREP -->|XLSX| X["SP_CHGT_CONVERTIR_XLSX_EN_CSV<br/>CSV dans _conversion_chgt"]
    X --> PREP
    PREP -->|COPY| B[[TMP_CHGT_BRUT<br/>table temporaire, tout en texte]]
    B -->|"contrôles : structure, types, longueurs<br/>lignes en défaut écartées"| T[[TMP_CHGT_CIBLE<br/>table temporaire typée comme la finale]]

    T -->|"INSERT OVERWRITE / INSERT<br/>transaction + contrôle des comptes"| F[(Table finale<br/>créée si absente)]

    PREP --> LF[(LOG_CHARGEMENT_FICHIER<br/>1 ligne par fichier)]
    PREP --> LE[(LOG_CHARGEMENT_ERREUR<br/>1 ligne par anomalie)]
    P --> LF
    P --> LE
    LF --> V[/V_CHARGEMENT_EXECUTION<br/>bilan par appel/]
    P -->|fin d'appel| N[SP_CHGT_NETTOYER_CONVERSIONS<br/>supprime les CSV convertis]
    P -->|JSON : statut, fichiers, lignes| A
```

## Couches

| Couche | Objets | Rôle |
| --- | --- | --- |
| Entrée | Stage (existant), `META_CHARGEMENT_FICHIER` | Les fichiers à charger, et la règle qui dit où et comment les charger |
| Orchestration | `SP_CHARGER_FICHIERS` | Rapproche chaque fichier de sa règle, traite table par table, écrit la table finale, rend le JSON à Airflow |
| Préparation | `SP_CHGT_PREPARER_FICHIER`, `SP_CHGT_CONVERTIR_XLSX_EN_CSV` | Convertit les XLSX, lit le fichier, contrôle la structure et les valeurs, remplit la table temporaire |
| Zone de travail | `TMP_CHGT_BRUT`, `TMP_CHGT_CIBLE` (tables `TEMPORARY`) | Lecture brute puis données typées ; supprimées en fin d'appel |
| Cible | Table finale | Écrite seulement si les contrôles passent, dans une transaction ; inchangée en cas d'échec |
| Suivi | `LOG_CHARGEMENT_FICHIER`, `LOG_CHARGEMENT_ERREUR`, `V_CHARGEMENT_EXECUTION` | Statut et comptes par fichier, anomalies, bilan par appel |
| Utilitaires | `FN_CHGT_NORMALISER_NOM`, `FN_CHGT_LITTERAL`, `FN_CHGT_TYPE_SQL`, `FN_CHGT_MAINTENANT`, `SP_CHGT_NETTOYER_CONVERSIONS` | Noms de colonnes, SQL dynamique, types, heure de Paris, nettoyage des CSV convertis |

## Règles de décision

| Situation | Résultat |
| --- | --- |
| Colonne manquante, ordre des colonnes changé | Fichier refusé (`ERREUR`), table finale inchangée |
| Colonne en plus dans le fichier | Colonne ignorée, chargé en avertissement |
| Lignes en défaut (illisibles, mal formées, valeur incompatible) | Lignes écartées, le reste est chargé en avertissement |
| Plus de 5 % de lignes écartées, ou aucune ligne valide | Fichier refusé |
| Table finale absente | Créée avec les colonnes du fichier |
| Un fichier d'une table en erreur | Les autres fichiers de la même table passent `ANNULE` |
| Échec pendant l'écriture | `ROLLBACK`, table finale inchangée |
