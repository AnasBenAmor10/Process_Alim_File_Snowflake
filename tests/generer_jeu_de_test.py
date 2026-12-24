"""
Génère le jeu de test du mécanisme de chargement :
  - tests/fichiers/*            : les fichiers d'exemple (un par cas), à déposer à la main si besoin
  - tests/01_deposer_fichiers.sql : script Snowflake qui dépose ces mêmes fichiers dans le sous-dossier
                                    tests_chargement/ d'un stage existant (procédure Python anonyme,
                                    contenu embarqué en base64). Aucun stage n'est créé.
Relancer après toute modification :  python3 tests/generer_jeu_de_test.py
"""
import base64, io, os
from datetime import date
from openpyxl import Workbook

ICI = os.path.dirname(os.path.abspath(__file__))
DOSSIER = os.path.join(ICI, 'fichiers')
SOUS_DOSSIER = 'tests_chargement'   # seul dossier du stage touché par les tests

ENTETE = 'ID;NOM;DATE_NAISSANCE;MONTANT'
fichiers = {
    # Règle CLIENT : table existante TEST_CHGT_CLIENT, séparateur ;, décimale virgule, dates JJ/MM/AAAA
    'clients_01_ok.csv':                 f'{ENTETE}\n1;Dupont;15/03/1985;1250,50\n2;Martin;01/12/1990;300\n3;"Durand; Paul";28/02/1975;-12,75\n',
    'clients_02_colonne_manquante.csv':  'ID;NOM;DATE_NAISSANCE\n1;Dupont;15/03/1985\n',
    'clients_03_colonne_en_plus.csv':    f'{ENTETE};VILLE\n1;Dupont;15/03/1985;1250,50;Paris\n2;Martin;01/12/1990;300;Lyon\n',
    'clients_04_ordre_change.csv':       'NOM;ID;DATE_NAISSANCE;MONTANT\nDupont;1;15/03/1985;1250,50\n',
    'clients_05_type_change.csv':        f'{ENTETE}\n1;Dupont;15/03/1985;abc\n2;Martin;45/13/1990;300\n',
    'clients_06_vide.csv':               f'{ENTETE}\n',
    'clients_07_valeur_nulle.csv':       f'{ENTETE}\n;Dupont;15/03/1985;10\n2;Martin;01/12/1990;20\n',
    'clients_08_lignes_mal_formees.csv': f'{ENTETE}\n1;Dupont;15/03/1985;10\n2;Martin;01/12/1990;20;en trop\n3;Durand\n',
    'clients_09_longueur.csv':           f'{ENTETE}\n1;{"X" * 60};15/03/1985;10\n',
    'clients_10_decimales.csv':          f'{ENTETE}\n1;Dupont;15/03/1985;10,555\n',
    'clients_11_entete_libre_ligne_vide.csv':
        '﻿Id;Nom ;Date naissance;Montant (€)\n1;Dupont;15/03/1985;10\n\n;;;\n2;Martin;01/12/1990;20\n',
    'clients_12a_ok.csv':                f'{ENTETE}\n1;Dupont;15/03/1985;10\n',
    'clients_12b_ko.csv':                'ID;NOM\n1;Dupont\n',
    'clients_19_simulation.csv':         f'{ENTETE}\n1;Simulation;15/03/1985;10\n',
    # Règle PRODUIT : table absente, créée avec types déduits (options.typage_creation = INFERE), séparateur ,
    'produits_13_table_absente.csv':
        'Code produit,Libellé,Prix,Stock,Date création,Actif\nP001,Clavier,25.90,10,2024-01-15,TRUE\n'
        'P002,Souris,12.5,0,2024-02-01,FALSE\nP003,"Ecran 27, 4K",349.99,3,2024-03-10,TRUE\n',
    # Règle STOCK : sans en-tête, table existante, correspondance par position
    'stock_16_sans_entete.csv':          'A01;15\nA02;0\nA03;7\n',
    # Règle MOUVEMENT : APPEND, une ligne de titre avant l'en-tête, table absente (colonnes VARCHAR)
    'mouvements_17_append.csv':          'Export des mouvements du 16/12/2026\nDATE;CODE;QUANTITE\n2026-12-16;A01;5\n2026-12-16;A02;-2\n',
    # Règle CONFIG : volontairement mal renseignée (clé OPTIONS inconnue) => CONFIG_INVALIDE
    'config_20_cle_inconnue.csv':        f'{ENTETE}\n1;Config;15/03/1985;10\n',
    # Aucune règle
    'inconnu_18.txt':                    'ceci ne correspond a aucune regle\n',
}

def xlsx(feuille, lignes):
    wb = Workbook()
    ws = wb.active
    ws.title = feuille
    for l in lignes:
        ws.append(l)
    b = io.BytesIO()
    wb.save(b)
    return b.getvalue()

binaires = {
    # Règle VENTE : XLSX, feuille "Ventes", titre + ligne vide + en-tête (LIGNE_ENTETE = 3), table absente
    'ventes_14_xlsx_avec_titre.xlsx': xlsx('Ventes', [
        ['Rapport des ventes - decembre 2026'], [],
        ['Date vente', 'Magasin', 'Montant', 'Quantité'],
        [date(2026, 12, 1), 'Tunis', 1520.5, 12],
        [date(2026, 12, 2), 'Sousse', 980, 7],
        [date(2026, 12, 3), 'Sfax', 0.75, 1],
    ]),
    'ventes_15_feuille_absente.xlsx': xlsx('Feuil1', [['Date vente', 'Magasin', 'Montant', 'Quantité'], [date(2026, 12, 1), 'Tunis', 10, 1]]),
}

os.makedirs(DOSSIER, exist_ok=True)
contenus = {}
for nom, texte in fichiers.items():
    data = texte.encode('utf-8')
    contenus[nom] = data
for nom, data in binaires.items():
    contenus[nom] = data
for nom, data in contenus.items():
    with open(os.path.join(DOSSIER, nom), 'wb') as f:
        f.write(data)

lignes_py = ',\n'.join(f"        '{nom}': '{base64.b64encode(data).decode()}'" for nom, data in sorted(contenus.items()))
sql = f"""-- =====================================================================
-- TESTS 01 - Dépôt des fichiers de test dans le sous-dossier {SOUS_DOSSIER}/ d'un stage existant
-- Fichier généré par tests/generer_jeu_de_test.py : ne pas modifier à la main.
-- Les mêmes fichiers sont dans tests/fichiers/ (dépôt manuel possible via Snowsight ou PUT).
--
-- Aucun stage n'est créé. Seul le sous-dossier {SOUS_DOSSIER}/ est vidé puis rempli :
-- le reste du stage n'est pas touché.
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA ED_UPLOADS;

-- >>> À RENSEIGNER : ton stage existant (interne, nom complet, sans @). Même valeur dans tests/02.
SET STAGE_TEST = 'BD_LEGACY_SDD_C3.BSPOC.MON_STAGE_EXISTANT';

SET STAGE_TEST_N = (SELECT UPPER(LTRIM(TRIM($STAGE_TEST), '@')));
SET ORDRE_REMOVE = (SELECT 'REMOVE @' || $STAGE_TEST_N || '/{SOUS_DOSSIER}/');
SET ORDRE_LIST   = (SELECT 'LIST @' || $STAGE_TEST_N || '/{SOUS_DOSSIER}/');

-- Vide uniquement le sous-dossier {SOUS_DOSSIER}/
EXECUTE IMMEDIATE $ORDRE_REMOVE;

WITH DEPOSER_FICHIERS_TEST AS PROCEDURE(P_STAGE VARCHAR)
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'deposer'
AS
$$
import base64, io

def deposer(session, stage):
    fichiers = {{
{lignes_py}
    }}
    for nom, contenu in fichiers.items():
        session.file.put_stream(io.BytesIO(base64.b64decode(contenu)), '@' + stage + '/{SOUS_DOSSIER}/' + nom,
                                auto_compress=False, overwrite=True)
    return {{'nb_fichiers': len(fichiers), 'fichiers': sorted(fichiers)}}
$$
CALL DEPOSER_FICHIERS_TEST($STAGE_TEST_N);

EXECUTE IMMEDIATE $ORDRE_LIST;   -- {len(contenus)} fichiers attendus
"""
with open(os.path.join(ICI, '01_deposer_fichiers.sql'), 'w', encoding='utf-8') as f:
    f.write(sql)
print(len(contenus), 'fichiers générés dans', DOSSIER)
