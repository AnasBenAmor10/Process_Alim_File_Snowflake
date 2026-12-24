-- =====================================================================
-- 02 - SP_CHGT_CONVERTIR_XLSX_EN_CSV : convertit une feuille XLSX en CSV (Python / Snowpark)
--
-- Appelée par SP_CHGT_PREPARER_FICHIER quand le fichier reçu est un XLSX (ou XLSM).
-- Entrée  : P_FICHIER_SOURCE '@BD.SCHEMA.STAGE/chemin/fichier.xlsx'
--           P_FICHIER_CIBLE  '@BD.SCHEMA.STAGE/chemin/fichier.csv' (en pratique : sous-dossier _conversion_chgt/<id_execution>/ du stage source)
--           P_NOM_FEUILLE    feuille à lire (NULL = première feuille)
-- Sortie  : VARIANT {statut, feuille, nb_lignes, nb_colonnes, fichier_csv}
--           Exception si le fichier est illisible ou si la feuille n'existe pas.
--
-- Le CSV produit : séparateur ',', délimiteur de texte '"', UTF-8, fin de ligne \n.
-- Toutes les lignes de la feuille sont recopiées telles quelles (titres et en-tête compris),
-- avec le même nombre de colonnes sur chaque ligne : LIGNE_ENTETE
-- de la règle s'appliquent donc comme pour un CSV.
-- Valeurs : dates en AAAA-MM-JJ, dates-heures en AAAA-MM-JJ HH:MI:SS, booléens TRUE/FALSE,
-- nombres sans notation locale (point décimal), formules : dernière valeur calculée par Excel.
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA ED_UPLOADS;
CREATE OR REPLACE PROCEDURE SP_CHGT_CONVERTIR_XLSX_EN_CSV(
    P_FICHIER_SOURCE VARCHAR,
    P_FICHIER_CIBLE  VARCHAR,
    P_NOM_FEUILLE    VARCHAR
)
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python', 'openpyxl')
HANDLER = 'convertir'
EXECUTE AS CALLER
AS
$$
import csv
import datetime
import io

from openpyxl import load_workbook


def _texte(valeur):
    """Valeur de cellule -> texte CSV, sans dépendre des formats d'affichage Excel."""
    if valeur is None:
        return ''
    if isinstance(valeur, bool):
        return 'TRUE' if valeur else 'FALSE'
    if isinstance(valeur, datetime.datetime):
        if valeur.hour == 0 and valeur.minute == 0 and valeur.second == 0 and valeur.microsecond == 0:
            return valeur.strftime('%Y-%m-%d')
        if valeur.microsecond:
            return valeur.strftime('%Y-%m-%d %H:%M:%S.%f')
        return valeur.strftime('%Y-%m-%d %H:%M:%S')
    if isinstance(valeur, datetime.date):
        return valeur.strftime('%Y-%m-%d')
    if isinstance(valeur, datetime.time):
        return valeur.strftime('%H:%M:%S')
    if isinstance(valeur, datetime.timedelta):
        return str(valeur)
    if isinstance(valeur, float):
        if valeur.is_integer() and abs(valeur) < 1e15:
            return str(int(valeur))
        return repr(valeur)
    return str(valeur)


def convertir(session, p_fichier_source, p_fichier_cible, p_nom_feuille):
    if not p_fichier_source or not p_fichier_cible:
        raise ValueError('SP_CHGT_CONVERTIR_XLSX_EN_CSV : fichier source et fichier cible obligatoires')

    flux = session.file.get_stream(p_fichier_source)
    contenu = io.BytesIO(flux.read())
    classeur = load_workbook(contenu, read_only=True, data_only=True)

    if p_nom_feuille:
        if p_nom_feuille not in classeur.sheetnames:
            raise ValueError("Feuille '%s' absente du fichier (feuilles : %s)"
                             % (p_nom_feuille, ', '.join(classeur.sheetnames)))
        feuille = classeur[p_nom_feuille]
    else:
        feuille = classeur.worksheets[0]

    lignes = []
    largeur = 0
    for ligne in feuille.iter_rows(values_only=True):
        valeurs = [_texte(v) for v in ligne]
        utile = len(valeurs)
        while utile > 0 and valeurs[utile - 1] == '':
            utile -= 1
        lignes.append(valeurs[:utile])
        largeur = max(largeur, utile)

    # lignes vides en fin de feuille (souvent présentes dans les exports Excel)
    while lignes and not lignes[-1]:
        lignes.pop()
    classeur.close()

    sortie = io.StringIO()
    ecrivain = csv.writer(sortie, delimiter=',', quotechar='"',
                          quoting=csv.QUOTE_MINIMAL, lineterminator='\n')
    for valeurs in lignes:
        ecrivain.writerow(valeurs + [''] * (largeur - len(valeurs)))

    session.file.put_stream(io.BytesIO(sortie.getvalue().encode('utf-8')),
                            p_fichier_cible, auto_compress=False, overwrite=True)

    return {
        'statut': 'OK',
        'feuille': feuille.title,
        'nb_lignes': len(lignes),
        'nb_colonnes': largeur,
        'fichier_csv': p_fichier_cible,
    }
$$;
