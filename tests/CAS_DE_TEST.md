# Cas de test du chargement de fichiers

25 cas, un fichier par cas, tous dans `tests/fichiers/`. Ils sont déposés et lancés par deux scripts :

- `tests/01_deposer_fichiers.sql` dépose les fichiers dans le sous-dossier `tests_chargement/` de ton stage.
- `tests/02_executer_tests.sql` crée les règles et les tables de test, lance un `CALL` par cas et compare l'attendu à l'obtenu.

## Lancer

1. Déployer le mécanisme : `livrable/ED_UPLOADS_SCRIPT_COMPLET.sql` en Run All.
2. Dans `tests/01` et `tests/02`, mettre ton stage interne dans `SET STAGE_TEST = '...'`, par exemple `BD_LEGACY_SDD_C3.ED_UPLOADS.STG_TEST`. Mettre la même valeur dans les deux.
3. Lancer `tests/01_deposer_fichiers.sql` en Run All. La dernière requête liste les 26 fichiers déposés.
4. Lancer `tests/02_executer_tests.sql` en Run All.
5. Lire les résultats de la section 4 de `tests/02` :
   - **4.1** : une ligne par cas, la colonne `RESULTAT` doit valoir `OK` partout ;
   - **4.2** : le contenu des tables finales ;
   - **4.3** : le détail des anomalies ;
   - **4.4** : le bilan par appel.

Seuls le sous-dossier `tests_chargement/`, les tables `TEST_CHGT_*` et les règles commentées `TEST ...` sont touchés. Le script peut être relancé : il nettoie d'abord les tests précédents.

## Résultat attendu par cas

`MESSAGE` est la colonne de `LOG_CHARGEMENT_FICHIER`. Les codes sont ceux de `LOG_CHARGEMENT_ERREUR`, avec leur niveau.

| N° | Fichier | Cas | Statut attendu | Codes | MESSAGE (début) |
| --- | --- | --- | --- | --- | --- |
| 01 | `clients_01_ok.csv` | Fichier conforme | `CHARGE` | | `3 ligne(s) chargee(s) sur 3 ...` |
| 02 | `clients_02_colonne_manquante.csv` | Colonne de la table absente du fichier | `ERREUR` | `COLONNE_MANQUANTE` (ERREUR) | `Erreurs : COLONNE_MANQUANTE ...` |
| 03 | `clients_03_colonne_en_plus.csv` | Colonne en plus (VILLE) | `CHARGE_AVEC_AVERTISSEMENT` | `COLONNE_EN_PLUS` (AVERTISSEMENT) | `2 ligne(s) chargee(s) ... Avertissements : COLONNE_EN_PLUS [VILLE]` |
| 04 | `clients_04_ordre_change.csv` | Colonnes inversées (NOM avant ID) | `ERREUR` | `ORDRE_COLONNES_CHANGE` (ERREUR) | `Erreurs : ORDRE_COLONNES_CHANGE ...` |
| 05 | `clients_05_type_change.csv` | Type incompatible sur toutes les lignes | `ERREUR` | `TYPE_INCOMPATIBLE` (AVERT.), `TOUTES_LIGNES_ECARTEES` (ERREUR) | `Erreurs : TOUTES_LIGNES_ECARTEES ...` |
| 06 | `clients_06_vide.csv` | En-tête seul, aucune donnée | `ERREUR` | `FICHIER_VIDE` (ERREUR) | `Erreurs : FICHIER_VIDE ...` |
| 07 | `clients_07_valeur_nulle.csv` | ID vide en NOT NULL sur 1 ligne sur 2 (seuil de test 50 %) | `CHARGE_AVEC_AVERTISSEMENT` | `VALEUR_NULLE_INTERDITE` (AVERT.) | `1 ligne(s) chargee(s) sur 2 ... 1 ligne(s) ecartee(s)` |
| 08 | `clients_08_lignes_mal_formees.csv` | Mauvais nombre de champs sur 2 lignes sur 3 | `ERREUR` | `LIGNES_MAL_FORMEES` (AVERT.), `TROP_DE_LIGNES_ECARTEES` (ERREUR) | `Erreurs : TROP_DE_LIGNES_ECARTEES ...` |
| 09 | `clients_09_longueur.csv` | Texte trop long sur la seule ligne | `ERREUR` | `LONGUEUR_DEPASSEE` (AVERT.), `TOUTES_LIGNES_ECARTEES` | `Erreurs : TOUTES_LIGNES_ECARTEES ...` |
| 10 | `clients_10_decimales.csv` | Décimales en trop sur la seule ligne | `ERREUR` | `DECIMALES_EN_TROP` (AVERT.), `TOUTES_LIGNES_ECARTEES` | `Erreurs : TOUTES_LIGNES_ECARTEES ...` |
| 11 | `clients_11_entete_libre_ligne_vide.csv` | En-tête avec accents et BOM, lignes vides | `CHARGE_AVEC_AVERTISSEMENT` | `LIGNES_VIDES` (AVERT.) | `2 ligne(s) chargee(s) ...` |
| 12a | `clients_12a_ok.csv` | Fichier valide, autre fichier de la même table en erreur | `ANNULE` | | `Fichier valide mais non charge : 1 autre(s) fichier(s) ...` |
| 12b | `clients_12b_ko.csv` | Fichier en erreur dans le même appel | `ERREUR` | `COLONNE_MANQUANTE` | `Erreurs : COLONNE_MANQUANTE ...` |
| 13 | `produits_13_table_absente.csv` | Table absente, types déduits | `CHARGE` | | `... Table creee a partir du fichier` |
| 14 | `ventes_14_xlsx_avec_titre.xlsx` | XLSX, titre avant l'en-tête, table absente | `CHARGE` | | `3 ligne(s) chargee(s) ... Table creee a partir du fichier` |
| 15 | `ventes_15_feuille_absente.xlsx` | XLSX sans la feuille attendue | `ERREUR` | `CONVERSION_XLSX` | `Erreurs : CONVERSION_XLSX ...` |
| 16 | `stock_16_sans_entete.csv` | Sans en-tête, colonnes par position | `CHARGE` | | `3 ligne(s) chargee(s) sur 3 ...` |
| 17 | `mouvements_17_append.csv` | APPEND, même fichier envoyé deux fois | `DEJA_CHARGE` (2e appel) | | `Fichier deja charge dans cette table (mode APPEND) ...` |
| 18 | `inconnu_18.txt` | Fichier sans règle | `NON_RECONNU` | `FICHIER_NON_RECONNU` | `Aucune regle active de META_CHARGEMENT_FICHIER ...` |
| 19 | `clients_19_simulation.csv` | Simulation (`P_DRY_RUN = TRUE`) | `A_CHARGER` | | `Simulation : fichier valide, 1 ligne(s) seraient chargees` |
| 20 | `config_20_cle_inconnue.csv` | Règle avec une clé OPTIONS mal écrite | `ERREUR` | `CONFIG_INVALIDE` | `Erreurs : CONFIG_INVALIDE ...` |
| 21 | `commandes_21_partiel_sous_seuil.csv` | 1 montant non numérique sur 40 lignes (2,5 %) | `CHARGE_AVEC_AVERTISSEMENT` | `TYPE_INCOMPATIBLE` (AVERT.) | `39 ligne(s) chargee(s) sur 40 ... TYPE_INCOMPATIBLE [MONTANT] : 1 ligne(s), 1re ligne 16` |
| 22 | `commandes_22_seuil_depasse.csv` | 2 lignes en défaut sur 20 (10 % > 5 %) | `ERREUR` | `TYPE_INCOMPATIBLE` (AVERT.), `TROP_DE_LIGNES_ECARTEES` (ERREUR) | `Erreurs : TROP_DE_LIGNES_ECARTEES ...` |
| 23 | `commandes_23_ligne_illisible.csv` | 1 ligne illisible par COPY sur 40 | `CHARGE_AVEC_AVERTISSEMENT` | `LIGNES_REJETEES` (AVERT.) | `39 ligne(s) chargee(s) ...` |
| 24 | `commandes_24_plusieurs_defauts.csv` | 3 lignes en défaut sur 100 (3 %) : texte trop long, ID vide, champ en trop | `CHARGE_AVEC_AVERTISSEMENT` | `LONGUEUR_DEPASSEE`, `VALEUR_NULLE_INTERDITE`, `LIGNES_MAL_FORMEES` (AVERT.) | `97 ligne(s) chargee(s) sur 100 ... 3 ligne(s) ecartee(s)` |
| 25 | `doublon_25_ambigu.csv` | Deux règles correspondent au fichier | `AMBIGU` | `FICHIER_AMBIGU` | `Plusieurs regles actives correspondent ...` |

Les règles de test :

| Règle | Fichiers | Table | Particularité |
| --- | --- | --- | --- |
| clients | `clients_*.csv` | `TEST_CHGT_CLIENT` (existante) | `seuil_lignes_rejetees` = 50 %, car les fichiers n'ont que 1 à 3 lignes |
| commandes | `commandes_*.csv` | `TEST_CHGT_COMMANDE` (existante) | Seuil par défaut, 5 % |
| produits, ventes | `produits_*.csv`, `ventes_*.xlsx` | créées par la procédure | Types déduits (`INFERE`) |
| stock | `stock_*.csv` | `TEST_CHGT_STOCK` (existante) | Sans en-tête |
| mouvements | `mouvements_*.csv` | créée | APPEND, ligne de titre |
| config | `config_*.csv` | | Clé OPTIONS volontairement fausse |
| doublon (2 règles) | `doublon_*.csv` | | Deux règles pour les mêmes fichiers |

## Ajouter un cas

1. Ajouter le fichier dans `tests/generer_jeu_de_test.py`.
2. Relancer `python3 tests/generer_jeu_de_test.py`, qui régénère `tests/fichiers/` et `tests/01`.
3. Dans `tests/02`, ajouter le `CALL` et la ligne attendue de la section 4.1.

## Détection automatique : `tests/03_tests_detection.sql`

Indépendant de `tests/01` et `tests/02`. Prérequis : `sql/08` déployé. Mettre ton stage dans `SET STAGE_TEST`, lancer en Run All, puis lire la section 5 : `RESULTAT = OK` sur les 13 lignes de 5.1. Seuls le sous-dossier `tests_detection/` du stage, les tables `TEST_DET_*` et les règles `TEST DETECTION ...` sont touchés ; règles et procédures de test sont supprimées en fin de script.

| Passage | Situation | Statut attendu |
| --- | --- | --- |
| T01 | Simulation : 2 nouveaux fichiers ; un fichier sans règle, un fichier dans `archives/` et un dans `_conversion_chgt/` ignorés | `SIMULATION_OK`, rien de déplacé |
| T02 | Vrai passage : les 2 fichiers chargés et archivés | `SUCCES` |
| T03 | Rien de nouveau | `AUCUN_FICHIER` |
| T04 | Fichier en erreur (colonne manquante) : reste à la racine | `ECHEC` |
| T05 | Dernier état `ERREUR` : retraité | `ECHEC` |
| T06 | Même passage en mode Airflow (`P_ERREUR_SI_KO = TRUE`) | exception `-20001` |
| T07 | Fichier valide de la même table : `ANNULE`, reste à la racine | `ECHEC` |
| T08 | Fichier en erreur retiré : le fichier annulé est chargé et archivé | `SUCCES` |
| T09 | Plus rien à charger | `AUCUN_FICHIER` |
| T10 | Même nom redéposé en `APPEND` : rechargé (pas de `DEJA_CHARGE`) | `SUCCES` |
| T11 | Déjà chargé, déplacement à reprendre : archivé sans être rechargé | `SUCCES` |
| T12 | Même situation avec `P_FORCER = TRUE` : rechargé puis archivé | `SUCCES` |
| T13 | `P_STAGE` mal formé | exception `-20003` |

