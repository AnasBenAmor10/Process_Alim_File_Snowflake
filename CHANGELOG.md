# Changements

## Version 2 (branche feature/refonte-chargement-fichiers)

Refonte demandée par le tech lead.

**Chargement**
- Chaque fichier est d'abord chargé et contrôlé dans une table temporaire typée ; la table finale n'est écrite que si tous les fichiers de la table sont valides.
- Écriture finale par `INSERT OVERWRITE` (mode `OVERWRITE`) ou `INSERT` (mode `APPEND`) depuis la table temporaire, dans une transaction, avec contrôle du nombre de lignes écrites avant `COMMIT`.
- Plus de `TRUNCATE` ni de `SWAP` : en cas d'échec, `ROLLBACK` et table finale inchangée. Les tables temporaires sont supprimées en fin de traitement.
- Mode `TRUNCATE`/`FULL` renommé `OVERWRITE`.

**Formats**
- XLSX / XLSM : conversion en CSV par `SP_CHGT_CONVERTIR_XLSX_EN_CSV` (Python, openpyxl), feuille paramétrable. CSV : `COPY` direct.
- Lignes à ignorer et présence de l'en-tête paramétrables séparément (`NB_LIGNES_A_IGNORER`, `AVEC_ENTETE`).
- Valeurs NULL, séparateur décimal, formats de date et d'horodatage, encodage paramétrables par règle.

**Contrôles**
- Colonne manquante : erreur. Colonne en plus : chargé avec avertissement (ou erreur, au choix). Ordre changé, type incompatible, longueur dépassée, décimales en trop, NULL interdit, doublon d'en-tête, lignes mal formées, fichier vide : erreur.
- En-tête comparé aux colonnes de la table par nom normalisé (majuscules, accents retirés, caractères spéciaux remplacés par `_`).
- Table absente : créée à partir du fichier (colonnes `VARCHAR`, ou types déduits avec `TYPAGE_CREATION = 'INFERE'`), avec colonnes techniques `NOM_FICHIER`, `NUM_LIGNE_FICHIER`, `ID_EXECUTION`, `DT_INSERT`.

**Tables (noms explicites)**
- `META_TABLE_FICHIER` → `META_CHARGEMENT_FICHIER`
- `LOG_RUN` → `LOG_CHARGEMENT_EXECUTION`
- `LOG_FICHIER` → `LOG_CHARGEMENT_FICHIER` (lignes du fichier, lignes en table temporaire, lignes en table finale, écart)
- nouvelle `LOG_CHARGEMENT_ERREUR` : une ligne par anomalie (niveau, code, colonne, nombre de lignes, première ligne, exemple de valeur)
- Vue `V_FICHIERS_CHARGES` non reprise : le suivi se lit directement dans `LOG_CHARGEMENT_FICHIER` (requêtes dans `sql/05`)

**Procédure**
- `SP_CHARGER_FICHIERS` garde son nom et ses quatre premiers paramètres ; nouveau paramètre `P_FORCER`. Le JSON rendu garde la clé `run_id`.
- Jeu de test complet dans `tests/`, script de migration `sql/06`.

**Stages**
- Aucun stage n'est créé par les scripts. Les CSV issus des XLSX sont écrits dans le sous-dossier `_conversion_chgt/<id_execution>/` du stage source et supprimés en fin d'appel.
- Le jeu de test utilise un stage existant, renseigné dans `SET STAGE_TEST`, et seulement son sous-dossier `tests_chargement/`.
