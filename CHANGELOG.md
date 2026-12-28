# Changements

## Version 3 (branche feature/simplification-table-parametres)

**Airflow : archivage par SP_ARCHIVE_LOT, DAG DRC toutes les 30 minutes (28/12/2026, dossier `airflow/`)**
- `SP_LANCER_CHARGEMENT` charge les fichiers, puis appelle elle-même la procédure existante `BD_ADM_OPS_TRV_HPRD.SH_PLATFORM_ARCHIVE_C1.SP_ARCHIVE_LOT` (mode `DEPLACE`, un appel par fichier chargé avec succès) à la place de `COPY FILES` + `REMOVE`, note le résultat dans `CHEMIN_RANGEMENT`, puis échoue s'il reste un fichier en erreur (`-20001`) ou un archivage en échec (`-20004`). Nouveau paramètre `P_PROC_ARCHIVE` (nom complet de `SP_ARCHIVE_LOT`) ; l'ancienne signature à 4 paramètres est supprimée.
- Contrôle : un fichier en erreur n'est repris que s'il a été redéposé (nom, taille et date de dépôt comparés au dernier essai, colonnes `TAILLE_FICHIER_DEPOT` et `DT_DEPOT_FICHIER` ajoutées à `LOG_CHARGEMENT_FICHIER`) ; un fichier annulé est toujours repris.
- Un nom refusé par `SP_ARCHIVE_LOT` (espace, parenthèse, accent) : fichier chargé, laissé en place, noté `NON ARCHIVE`, plus proposé.
- DAG renommé `DAG_SNO_LEGACY_EDLM_DRC_CHARGEMENT_FICHIERS_BIE_quotidien`, rangé dans `drc/`, variable `var_dag_edlm_drc_chargement_fichiers` : `15,45 7-19 * * *` (7h15 à 19h45) ; 6 tâches, un seul `CALL` de chargement ; rien à traiter = arrêt du run en succès.
- Jeu de test Snowflake refait (21 passages, avec le vrai `SP_ARCHIVE_LOT`) ; exécution simulée du DAG en 5 scénarios.

**Airflow : contrôle et lancement séparés (25/12/2026, dossier `airflow/`)**
- Scripts du mécanisme (`sql/01` à `sql/07`, `livrable/`) et `SP_CHARGER_FICHIERS` inchangés ; tout ce qui sert à Airflow est dans `airflow/`.
- `airflow/sql/ED_UPLOADS_AIRFLOW.sql` : `SP_DETECTER_NOUVEAUX_FICHIERS(P_STAGE, P_FORCER)` liste la racine du stage et rend en JSON les fichiers à charger (jamais chargés, en erreur au dernier passage, ou redéposés) ; `SP_LANCER_CHARGEMENT(P_STAGE, P_FICHIERS, P_DRY_RUN, P_ERREUR_SI_KO)` charge ces fichiers, ou des noms donnés à la main, avec `SP_CHARGER_FICHIERS`, puis archive les fichiers chargés dans `archives/AAAAMMJJ/<id_execution>/`. Un fichier en erreur reste à la racine. Colonne `CHEMIN_RANGEMENT` ajoutée à `LOG_CHARGEMENT_FICHIER` par ce script.
- DAG `DAG_SNO_LEGACY_EDLM_ED_UPLOADS_CHARGEMENT_FICHIERS_BIE_2h` (remplacé le 28/12) : contrôle puis lancement toutes les 2 heures ; en lancement manuel avec des noms de fichiers, pas de contrôle. Jeu de test Snowflake de 16 passages et contrôles du DAG sous Airflow 3.1.8.

**Schéma ED_UPLOADS**
- Tout le mécanisme passe de `BD_LEGACY_SDD_C3.BSPOC` à `BD_LEGACY_SDD_C3.ED_UPLOADS` : table de règles, logs, vue, fonctions, procédures, tables temporaires de session. Une `TABLE_CIBLE` sans schéma va désormais dans `ED_UPLOADS`.
- La base n'est écrite que dans les `USE DATABASE` / `USE SCHEMA` en tête de chaque script ; les `CREATE` portent le nom seul ; le code des procédures préfixe par le schéma seul (`ED_UPLOADS.xxx`). La session qui appelle (Airflow) doit donc avoir `BD_LEGACY_SDD_C3` comme base courante ; une `TABLE_CIBLE` sans base est complétée avec la base courante.
- `sql/00_reprise_depuis_bspoc.sql` (remplace `sql/00_migration_v2_vers_v3.sql`) : recrée la table de règles dans `ED_UPLOADS` et y recopie les règles de `BSPOC` (V2 convertie ou V3 copiée, mêmes `ID_REGLE`, schéma des tables cibles gardé en clair), clone l'historique `LOG_CHARGEMENT_FICHIER`. Rien n'est supprimé dans `BSPOC`.

- `sql/07_regles_fichiers_edlm.sql` : règles `META_CHARGEMENT_FICHIER` des fichiers sources EDLM, une par table ED_UPLOADS de C3 (55, dont 5 inactives), avec TODO sur le stage, le séparateur des CSV, les motifs et le mode ; `docs/REGLES_EDLM_A_VALIDER.md` liste les points à valider, les doublons et les fichiers sans table.
- Jeu de test : 5 nouveaux cas (21 à 25) sur le seuil par défaut de 5 % (sous le seuil, au-delà, ligne illisible, plusieurs défauts sur 100 lignes) et un fichier `AMBIGU` ; contrôle du début du `MESSAGE` dans l'attendu / obtenu ; `tests/CAS_DE_TEST.md` donne le résultat attendu de chaque cas.
- Dossier `livrable/` : script complet, guide rapide et architecture réunis pour la remise.
- `livrable/ED_UPLOADS_SCRIPT_COMPLET.sql` (d'abord dans `sql/`) : `sql/01` à `sql/04` réunis en un seul script (Run All), exemples de `sql/05` en commentaire ; `sql/00` et `sql/06` n'y sont pas (reprises à lancer une seule fois).

**Vue V_CHARGEMENT_EXECUTION fiabilisée**
- Erreur imprévue dans `SP_CHARGER_FICHIERS` : les fichiers de l'appel encore `EN_COURS` ou `VALIDE` passent en `ERREUR` avec le message de l'erreur (l'appel ne reste plus « en cours » pour toujours).
- Un fichier `VALIDE` compte comme `EN_COURS` dans la vue.
- Nouvelle colonne `MODE_SIMULATION` dans `LOG_CHARGEMENT_FICHIER`, remplie par l'appel : la vue rend `SIMULATION_OK` / `SIMULATION_KO` comme le JSON envoyé à Airflow, y compris pour une simulation entièrement refusée.

**Table de règles plus simple**
- `META_CHARGEMENT_FICHIER` passe de 32 à 12 colonnes, dont 3 obligatoires (`NOM_STAGE`, `PATTERN_FICHIER`, `TABLE_CIBLE`). Le cas courant se déclare en une ligne de 3 valeurs.
- `TABLE_CIBLE` accepte `TABLE`, `SCHEMA.TABLE` ou `BD.SCHEMA.TABLE` (remplace `BASE_CIBLE`, `SCHEMA_CIBLE`, `TABLE_CIBLE`).
- `LIGNE_ENTETE` (numéro de la ligne d'en-tête, `0` = sans en-tête) remplace `AVEC_ENTETE` et `NB_LIGNES_A_IGNORER`.
- Les réglages rares (encodage, délimiteur de texte, valeurs NULL, séparateur décimal, formats de date, espaces, fichier vide, seuil de lignes rejetées, typage à la création, format forcé) passent dans une colonne `OPTIONS` en JSON ; seules les valeurs différentes du défaut y figurent.
- `NOM_REGLE` et `COMMENTAIRE` fusionnés dans `COMMENTAIRE` ; `DT_MAJ` retirée (jamais alimentée).
- Règles du tech lead fixées dans le code au lieu d'être des paramètres : ordre changé = erreur, colonne en plus = avertissement, table absente = créée (`CONTROLE_ORDRE_COLONNES`, `ACCEPTER_COLONNES_EN_PLUS`, `CREER_TABLE_SI_ABSENTE` retirées).

**Robustesse**
- Règle contrôlée avant lecture du fichier : clé `OPTIONS` inconnue (faute de frappe), valeur illisible, séparateur de plus d'un caractère, mode inconnu, nom de table mal formé (y compris plus de 3 parties) => `CONFIG_INVALIDE` avec la liste des problèmes, au lieu d'un réglage ignoré en silence.
- Nouveau cas de test 20 (clé `OPTIONS` mal orthographiée).
- `LISTAGG` sur zéro ligne renvoie `''` et non `NULL` dans Snowflake : les listes construites ainsi sont passées par `NULLIF(..., '')` avant d'être testées (faux `CONFIG_INVALIDE` sur une règle sans `OPTIONS`, colonnes sans nom, contrôles de données, déduction des types, table sans colonne technique).
- Table absente : créée avec **seulement les colonnes du fichier**, sans `NOM_FICHIER`, `NUM_LIGNE_FICHIER`, `ID_EXECUTION`, `DT_INSERT` (une table existante qui a ces colonnes continue d'être remplie).
- Listes construites par des boucles `FOR` dans la procédure au lieu de `FLATTEN(ARRAY_GENERATE_RANGE(1, :n))` / `SPLIT_TO_TABLE(:variable)`, qui ont rendu une liste vide sur Snowflake (`CREATE ... TMP_CHGT_BRUT (..., BOOLEAN, )`) : colonnes `C1..Ck` de lecture brute, colonnes `COL_001..` d'un fichier sans en-tête, valeurs lues comme NULL.

- **Chargement partiel** : une ligne en défaut (illisible, mauvais nombre de champs, type incompatible, texte trop long, décimales en trop, vide dans une colonne NOT NULL) est écartée et le reste du fichier est chargé, en `CHARGE_AVEC_AVERTISSEMENT`. Le `MESSAGE` de `LOG_CHARGEMENT_FICHIER` donne le nombre de lignes écartées et la raison ; le détail reste dans `LOG_CHARGEMENT_ERREUR` (niveau `AVERTISSEMENT`). Fichier refusé si aucune ligne n'est valide (`TOUTES_LIGNES_ECARTEES`, la table n'est pas vidée) ou si la part de lignes écartées dépasse `options.seuil_lignes_rejetees` (`TROP_DE_LIGNES_ECARTEES`). Colonne manquante et ordre changé restent des erreurs.
- `seuil_lignes_rejetees` devient un **pourcentage** des lignes de données lues (hors en-tête et lignes vides), **5 % par défaut**, entre 0 et 100. Le seuil V2 (nombre de lignes) n'est plus repris par `sql/00`. Règle de test clients à 50 % : test 07 (1 ligne sur 2 écartée) chargé en avertissement, test 08 (2 sur 3) refusé avec `TROP_DE_LIGNES_ECARTEES`.
- Fichier sans aucune anomalie chargé dans une table **déjà existante** : il finissait en `ERREUR` sans message ni ligne d'anomalie (`NB_ERREURS` à NULL, 0 ligne en table finale). Le comptage des anomalies rendait NULL sur une liste d'anomalies vide ; il est maintenant fait seul et ramené à 0.
- `LOG_CHARGEMENT_ERREUR` ne reçoit plus que les vraies anomalies (`ERREUR`, `AVERTISSEMENT`). Les lignes `INFO` (`TABLE_CREEE`, `STRUCTURE_DEFINIE`, `COLONNE_OPTIONNELLE_ABSENTE`) n'y sont plus écrites ; une table créée se voit dans `LOG_CHARGEMENT_FICHIER` (`TABLE_CREEE = TRUE`, « Table creee » dans `MESSAGE`).

**Lisibilité**
- `FN_CHGT_MAINTENANT()` remplace les 12 répétitions de `CONVERT_TIMEZONE('Europe/Paris', ...)`.
- `SP_CHGT_NETTOYER_CONVERSIONS` remplace le nettoyage des CSV issus des XLSX écrit deux fois dans `SP_CHARGER_FICHIERS`.

**Migration**
- Reprise des règles V2 : voir `sql/00_reprise_depuis_bspoc.sql` ci-dessus.
- `sql/06_migration_v1_vers_v2.sql` renommé `sql/06_migration_v1.sql` et adapté à la nouvelle table.

**3 tables au lieu de 4**
- `LOG_CHARGEMENT_EXECUTION` est supprimée : la vue `V_CHARGEMENT_EXECUTION` donne le bilan de chaque appel (comptes de fichiers, lignes chargées, durée, statut), calculé depuis `LOG_CHARGEMENT_FICHIER`. `SP_CHARGER_FICHIERS` n'écrit plus de ligne par appel.
- Ce qui n'est plus gardé : utilisateur, rôle, entrepôt et paramètres de l'appel ; la trace d'un appel qui échoue avant le premier fichier ; les appels sans fichier (`AUCUN_FICHIER`, encore dans le JSON rendu).
- Une table `LOG_CHARGEMENT_EXECUTION` déjà créée n'est pas supprimée par les scripts : elle reste consultable et peut être supprimée à la main.

Procédures de contrôle, appel Airflow, paramètres et JSON rendu de `SP_CHARGER_FICHIERS` inchangés.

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
- `LOG_RUN` → `LOG_CHARGEMENT_EXECUTION` (remplacée par la vue `V_CHARGEMENT_EXECUTION` en version 3)
- `LOG_FICHIER` → `LOG_CHARGEMENT_FICHIER` (lignes du fichier, lignes en table temporaire, lignes en table finale, écart)
- nouvelle `LOG_CHARGEMENT_ERREUR` : une ligne par anomalie (niveau, code, colonne, nombre de lignes, première ligne, exemple de valeur)
- Vue `V_FICHIERS_CHARGES` non reprise : le suivi se lit directement dans `LOG_CHARGEMENT_FICHIER` (requêtes dans `sql/05`)

**Procédure**
- `SP_CHARGER_FICHIERS` garde son nom et ses quatre premiers paramètres ; nouveau paramètre `P_FORCER`. Le JSON rendu garde la clé `run_id`.
- Jeu de test complet dans `tests/`, script de migration `sql/06`.

**Stages**
- Aucun stage n'est créé par les scripts. Les CSV issus des XLSX sont écrits dans le sous-dossier `_conversion_chgt/<id_execution>/` du stage source et supprimés en fin d'appel.
- Le jeu de test utilise un stage existant, renseigné dans `SET STAGE_TEST`, et seulement son sous-dossier `tests_chargement/`.
