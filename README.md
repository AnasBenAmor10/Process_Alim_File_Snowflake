# Process_Alim_File_Snowflake

Procédure Snowflake qui charge dans des tables une liste de fichiers de stages. Airflow détecte les nouveaux fichiers et envoie toute la liste en un seul appel ; la procédure retrouve les règles dans une table de paramétrage, exécute les `COPY INTO` et journalise le résultat.

Tous les objets sont créés dans `BD_LEGACY_SDD_C3.BSPOC`.

## Contenu

| Fichier | Rôle |
| --- | --- |
| [`docs/MECANISME.md`](docs/MECANISME.md) | Architecture et mécanisme détaillés |
| [`sql/01_tables.sql`](sql/01_tables.sql) | `META_TABLE_FICHIER` (paramétrage), `LOG_RUN`, `LOG_FICHIER`, vue `V_FICHIERS_CHARGES` |
| [`sql/02_procedure_sp_charger_fichiers.sql`](sql/02_procedure_sp_charger_fichiers.sql) | Procédure `SP_CHARGER_FICHIERS` |
| [`sql/03_exemple_utilisation.sql`](sql/03_exemple_utilisation.sql) | Exemple : règle, appels, suivi |

## Principe

```sql
CALL BD_LEGACY_SDD_C3.BSPOC.SP_CHARGER_FICHIERS(
    ARRAY_CONSTRUCT('@BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT/clients_20261215.csv',     -- toute la liste d'Airflow,
                    '@BD_LEGACY_SDD_C3.BSPOC.STG_COMMANDE/commandes_20261215.csv'), -- tous stages confondus
    NULL,                                                -- P_STAGE : facultatif (chemins relatifs)
    FALSE,                                               -- P_DRY_RUN
    TRUE);                                               -- P_ERREUR_SI_KO : exception si un fichier échoue
```

- Fichier sans règle : `NON_RECONNU` ; fichier avec plusieurs règles : `AMBIGU` (refusé).
- Mode `TRUNCATE` : chargement dans une copie, puis `SWAP` avec la table cible seulement si tout est en ordre.
- Mode `APPEND` : `COPY INTO` direct, un fichier déjà chargé n'est pas rechargé.
- Résultat : un JSON, plus une ligne par appel dans `LOG_RUN` et une ligne par fichier dans `LOG_FICHIER`.

## Mise en place

1. Exécuter `sql/01_tables.sql` puis `sql/02_procedure_sp_charger_fichiers.sql`.
2. Déclarer une règle dans `META_TABLE_FICHIER` (voir `sql/03`).
3. Tester en `P_DRY_RUN = TRUE`, puis avec un vrai fichier.

Le SQL n'a pas encore été exécuté sur Snowflake : voir la section « Points à valider en test » de la documentation.
