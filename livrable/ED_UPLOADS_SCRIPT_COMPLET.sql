-- =====================================================================
-- ED_UPLOADS : script complet a jour (25/12/2026)
-- Un Run All installe tout, dans l'ordre : 01 tables, 02 conversion xlsx,
-- 03 preparation du fichier, 04 SP_CHARGER_FICHIERS, 08 SP_CHARGER_NOUVEAUX_FICHIERS
-- (detection des fichiers deposes a la racine du stage et archivage, appelee par le DAG Airflow).
-- La partie 05 (exemples) est en commentaire a la fin.
-- Non inclus (a lancer une seule fois, seulement en cas de reprise) : sql/00 et sql/06.
-- =====================================================================


-- >>>>>>>>>>>>>>>>>>>> 01_tables.sql >>>>>>>>>>>>>>>>>>>>
-- =====================================================================
-- 01 - Objets du mécanisme de chargement de fichiers (schéma ED_UPLOADS de BD_LEGACY_SDD_C3)
--
--   META_CHARGEMENT_FICHIER    : paramétrage, une ligne = une règle (famille de fichiers -> table)
--                                3 colonnes obligatoires, le reste a une valeur par défaut
--   LOG_CHARGEMENT_FICHIER     : une ligne par fichier reçu (lignes du fichier vs lignes chargées)
--   LOG_CHARGEMENT_ERREUR      : une ligne par anomalie (ERREUR, AVERTISSEMENT), rien d'autre
--   V_CHARGEMENT_EXECUTION     : vue, une ligne par appel, calculée depuis LOG_CHARGEMENT_FICHIER
--   FN_CHGT_NORMALISER_NOM, FN_CHGT_LITTERAL, FN_CHGT_TYPE_SQL, FN_CHGT_MAINTENANT : fonctions utilitaires
--
-- Version précédente déjà déployée dans BSPOC : exécuter d'abord sql/00_reprise_depuis_bspoc.sql,
-- qui recopie les règles et l'historique dans ED_UPLOADS sans rien supprimer dans BSPOC.
--
-- Script rejouable : CREATE ... IF NOT EXISTS pour les tables, OR REPLACE pour le reste.
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA ED_UPLOADS;

-- ---------------------------------------------------------------------
-- 1. Paramétrage
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS META_CHARGEMENT_FICHIER (
    ID_REGLE         NUMBER(38,0) AUTOINCREMENT START 1 INCREMENT 1 ORDER,
    -- Obligatoire : quels fichiers, vers quelle table
    NOM_STAGE        VARCHAR(300)  NOT NULL,          -- BD.SCHEMA.STAGE (sans @)
    PATTERN_FICHIER  VARCHAR(500)  NOT NULL,          -- regex du chemin relatif au stage (correspondance complète)
    TABLE_CIBLE      VARCHAR(300)  NOT NULL,          -- TABLE, SCHEMA.TABLE ou BD.SCHEMA.TABLE
                                                      --   (BD par défaut : base courante, BD_LEGACY_SDD_C3 ; schéma par défaut : ED_UPLOADS)
    -- Facultatif : valeurs par défaut adaptées au cas courant
    SEPARATEUR       VARCHAR(5)    DEFAULT ';',       -- caractère, ou TAB
    LIGNE_ENTETE     NUMBER(5,0)   DEFAULT 1,         -- numéro de la ligne d'en-tête (3 = deux lignes de titre puis l'en-tête)
                                                      --   0 = pas d'en-tête : contrôle par position
    MODE_CHARGEMENT  VARCHAR(10)   DEFAULT 'OVERWRITE', -- OVERWRITE (INSERT OVERWRITE) | APPEND (INSERT)
    FEUILLE_XLSX     VARCHAR(200),                    -- XLSX : feuille à lire (NULL = première)
    OPTIONS          VARIANT,                         -- réglages rares, en JSON, voir la liste ci-dessous (NULL = aucun)
    ACTIF            BOOLEAN       DEFAULT TRUE,
    COMMENTAIRE      VARCHAR(1000),                   -- libellé libre de la règle
    DT_CREATION      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Clés acceptées dans OPTIONS (toutes facultatives ; une clé inconnue = erreur CONFIG_INVALIDE) :
--   encodage              'UTF8'     UTF8, ISO-8859-1, WINDOWS1252...
--   delimiteur_texte      '"'        caractère qui entoure les textes ; '' = aucun
--   valeurs_null          ''         valeurs lues comme NULL, séparées par | (ex : 'NULL|N/A') ; '' est toujours NULL
--   separateur_decimal    '.'        '.' ou ','
--   format_date           'AUTO'     ex : 'DD/MM/YYYY'
--   format_timestamp      'AUTO'     ex : 'DD/MM/YYYY HH24:MI:SS'
--   supprimer_espaces     true       espaces autour des valeurs
--   lignes_a_ignorer      0          fichier SANS en-tête (LIGNE_ENTETE = 0) : lignes de titre à sauter
--   accepter_fichier_vide false      false : fichier sans donnée = erreur (évite de vider la table)
--   seuil_lignes_rejetees 5          % maximum de lignes écartées (illisibles, mal formées, valeurs en défaut),
--                                    sur les lignes de données lues ; au-delà = fichier refusé
--   typage_creation       'VARCHAR'  table créée : 'VARCHAR' partout | 'INFERE' (types déduits des données)
--   format                'AUTO'     'AUTO' (selon l'extension) | 'CSV' | 'XLSX'
--
-- Règles fixes (demandes du tech lead, plus de paramètre) :
--   colonne manquante = erreur ; colonne en plus = chargée avec avertissement ;
--   ordre des colonnes changé = erreur ; table absente = créée à partir du fichier.

-- ---------------------------------------------------------------------
-- 2. Logs
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS LOG_CHARGEMENT_FICHIER (
    ID_EXECUTION               VARCHAR(36),
    ID_REGLE                   NUMBER(38,0),
    STAGE                      VARCHAR(300),
    NOM_FICHIER                VARCHAR(1000),
    FORMAT_FICHIER             VARCHAR(10),       -- CSV | XLSX
    FICHIER_CONVERTI           VARCHAR(1000),     -- XLSX : CSV produit (supprimé en fin d'appel)
    TABLE_CIBLE                VARCHAR(500),
    MODE_CHARGEMENT            VARCHAR(20),
    MODE_SIMULATION            BOOLEAN,           -- TRUE : appel en simulation (P_DRY_RUN), rien n'est écrit
    STATUT                     VARCHAR(30),       -- voir docs/MECANISME.md
    NB_COLONNES_FICHIER        NUMBER(38,0),
    NB_COLONNES_TABLE          NUMBER(38,0),      -- colonnes métier de la table (hors colonnes techniques)
    NB_LIGNES_FICHIER          NUMBER(38,0),      -- lignes de données présentes dans le fichier (hors lignes ignorées)
    NB_LIGNES_REJETEES         NUMBER(38,0),      -- lignes illisibles (guillemet non fermé, encodage...)
    NB_LIGNES_VIDES            NUMBER(38,0),      -- lignes sans aucune valeur, non chargées
    NB_LIGNES_TABLE_TEMPORAIRE NUMBER(38,0),      -- lignes du fichier chargées et contrôlées en table temporaire
    NB_LIGNES_TABLE_FINALE     NUMBER(38,0),      -- lignes du fichier écrites en table finale
    ECART_LIGNES               NUMBER(38,0),      -- NB_LIGNES_FICHIER - NB_LIGNES_TABLE_FINALE
    NB_ERREURS                 NUMBER(38,0),
    NB_AVERTISSEMENTS          NUMBER(38,0),
    TABLE_CREEE                BOOLEAN,
    MESSAGE                    VARCHAR,
    QUERY_ID_COPY              VARCHAR(100),
    QUERY_ID_INSERTION         VARCHAR(100),
    DT_DEBUT                   TIMESTAMP_NTZ,
    DT_FIN                     TIMESTAMP_NTZ,
    CHEMIN_RANGEMENT           VARCHAR(2000)      -- SP_CHARGER_NOUVEAUX_FICHIERS : chemin dans archives/, ou ECHEC DEPLACEMENT ...
);
-- Table créée avant l'ajout de MODE_SIMULATION (ou recopiée depuis BSPOC par sql/00) : colonne ajoutée
ALTER TABLE ED_UPLOADS.LOG_CHARGEMENT_FICHIER ADD COLUMN IF NOT EXISTS MODE_SIMULATION BOOLEAN;
-- Table créée avant SP_CHARGER_NOUVEAUX_FICHIERS (sql/08) : colonne ajoutée
ALTER TABLE ED_UPLOADS.LOG_CHARGEMENT_FICHIER ADD COLUMN IF NOT EXISTS CHEMIN_RANGEMENT VARCHAR(2000);

CREATE TABLE IF NOT EXISTS LOG_CHARGEMENT_ERREUR (
    ID_ANOMALIE                NUMBER(38,0) AUTOINCREMENT START 1 INCREMENT 1 ORDER,
    ID_EXECUTION               VARCHAR(36),
    ID_REGLE                   NUMBER(38,0),
    STAGE                      VARCHAR(300),
    NOM_FICHIER                VARCHAR(1000),
    TABLE_CIBLE                VARCHAR(500),
    NIVEAU                     VARCHAR(20),       -- ERREUR | AVERTISSEMENT
    CODE_ANOMALIE              VARCHAR(50),       -- COLONNE_MANQUANTE, COLONNE_EN_PLUS, TYPE_INCOMPATIBLE... (voir docs)
    COLONNE                    VARCHAR(2000),
    NB_LIGNES                  NUMBER(38,0),      -- nombre de lignes concernées
    NUMERO_LIGNE               NUMBER(38,0),      -- première ligne concernée (numéro dans le fichier)
    EXEMPLE_VALEUR             VARCHAR(1000),
    MESSAGE                    VARCHAR,
    DT_ANOMALIE                TIMESTAMP_NTZ
);

-- ---------------------------------------------------------------------
-- 2 bis. Vue de synthèse par appel (remplace l'ancienne table LOG_CHARGEMENT_EXECUTION)
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW V_CHARGEMENT_EXECUTION AS
SELECT ID_EXECUTION,
       MIN(DT_DEBUT)                                                  AS DT_DEBUT,
       MAX(DT_FIN)                                                    AS DT_FIN,
       DATEDIFF('second', MIN(DT_DEBUT), MAX(DT_FIN))                 AS DUREE_SECONDES,
       COUNT(*)                                                       AS NB_FICHIERS_RECUS,
       COUNT_IF(STATUT IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT'))    AS NB_FICHIERS_CHARGES,
       COUNT_IF(STATUT = 'DEJA_CHARGE')                               AS NB_FICHIERS_DEJA_CHARGES,
       COUNT_IF(STATUT = 'ERREUR')                                    AS NB_FICHIERS_EN_ERREUR,
       COUNT_IF(STATUT = 'ANNULE')                                    AS NB_FICHIERS_ANNULES,
       COUNT_IF(STATUT = 'NON_RECONNU')                               AS NB_FICHIERS_NON_RECONNUS,
       COUNT_IF(STATUT = 'AMBIGU')                                    AS NB_FICHIERS_AMBIGUS,
       COUNT_IF(STATUT = 'A_CHARGER')                                 AS NB_FICHIERS_A_CHARGER,
       COALESCE(SUM(NB_AVERTISSEMENTS), 0)                            AS NB_AVERTISSEMENTS,
       COALESCE(SUM(NB_LIGNES_TABLE_FINALE), 0)                       AS NB_LIGNES_CHARGEES,
       -- Simulation : colonne MODE_SIMULATION ; pour l'historique sans cette colonne, présence de fichiers A_CHARGER
       BOOLOR_AGG(COALESCE(MODE_SIMULATION, FALSE)) OR COUNT_IF(STATUT = 'A_CHARGER') > 0 AS MODE_SIMULATION,
       -- Mêmes règles que le statut rendu à Airflow par SP_CHARGER_FICHIERS
       CASE
           -- VALIDE : fichier contrôlé, pas encore écrit en table finale
           WHEN COUNT_IF(STATUT IN ('EN_COURS', 'VALIDE')) > 0                     THEN 'EN_COURS'
           WHEN (BOOLOR_AGG(COALESCE(MODE_SIMULATION, FALSE)) OR COUNT_IF(STATUT = 'A_CHARGER') > 0)
                AND COUNT_IF(STATUT IN ('ERREUR', 'NON_RECONNU', 'AMBIGU', 'ANNULE')) = 0 THEN 'SIMULATION_OK'
           WHEN BOOLOR_AGG(COALESCE(MODE_SIMULATION, FALSE)) OR COUNT_IF(STATUT = 'A_CHARGER') > 0 THEN 'SIMULATION_KO'
           WHEN COUNT_IF(STATUT IN ('ERREUR', 'NON_RECONNU', 'AMBIGU', 'ANNULE')) = 0
                AND COALESCE(SUM(NB_AVERTISSEMENTS), 0) > 0                         THEN 'SUCCES_AVEC_AVERTISSEMENTS'
           WHEN COUNT_IF(STATUT IN ('ERREUR', 'NON_RECONNU', 'AMBIGU', 'ANNULE')) = 0 THEN 'SUCCES'
           WHEN COUNT_IF(STATUT IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT')) = 0    THEN 'ECHEC'
           ELSE 'PARTIEL'
       END                                                            AS STATUT
  FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER
 GROUP BY ID_EXECUTION;

-- ---------------------------------------------------------------------
-- 3. Fonctions utilitaires
-- ---------------------------------------------------------------------
-- Nom de colonne normalisé : majuscules, sans accent, caractères spéciaux -> _, préfixe C_ s'il commence
-- par un chiffre. Appliqué des deux côtés (en-tête du fichier et colonnes de la table) pour les comparer.
CREATE OR REPLACE FUNCTION FN_CHGT_NORMALISER_NOM(P_NOM VARCHAR)
RETURNS VARCHAR
AS
$$
    IFF(
        REGEXP_LIKE(
            TRIM(REGEXP_REPLACE(UPPER(TRANSLATE(TRIM(REPLACE(P_NOM, CHR(65279), '')),
                     'àâäáãåçéèêëíìîïñóòôöõúùûüýÿÀÂÄÁÃÅÇÉÈÊËÍÌÎÏÑÓÒÔÖÕÚÙÛÜÝŸ',
                     'aaaaaaceeeeiiiinooooouuuuyyAAAAAACEEEEIIIINOOOOOUUUUYY')), '[^A-Z0-9]+', '_'), '_'),
            '[0-9].*'),
        'C_' || TRIM(REGEXP_REPLACE(UPPER(TRANSLATE(TRIM(REPLACE(P_NOM, CHR(65279), '')),
                     'àâäáãåçéèêëíìîïñóòôöõúùûüýÿÀÂÄÁÃÅÇÉÈÊËÍÌÎÏÑÓÒÔÖÕÚÙÛÜÝŸ',
                     'aaaaaaceeeeiiiinooooouuuuyyAAAAAACEEEEIIIINOOOOOUUUUYY')), '[^A-Z0-9]+', '_'), '_'),
        NULLIF(TRIM(REGEXP_REPLACE(UPPER(TRANSLATE(TRIM(REPLACE(P_NOM, CHR(65279), '')),
                     'àâäáãåçéèêëíìîïñóòôöõúùûüýÿÀÂÄÁÃÅÇÉÈÊËÍÌÎÏÑÓÒÔÖÕÚÙÛÜÝŸ',
                     'aaaaaaceeeeiiiinooooouuuuyyAAAAAACEEEEIIIINOOOOOUUUUYY')), '[^A-Z0-9]+', '_'), '_'), '')
    )
$$;

-- Texte -> littéral SQL sûr ('abc' ; les ' sont doublés, les \ échappés). NULL -> mot clé NULL.
CREATE OR REPLACE FUNCTION FN_CHGT_LITTERAL(P_TEXTE VARCHAR)
RETURNS VARCHAR
AS
$$
    IFF(P_TEXTE IS NULL, 'NULL',
        '''' || REPLACE(REPLACE(P_TEXTE, '\\', '\\\\'), '''', '''''') || '''')
$$;

-- Type SQL complet à partir des colonnes d'INFORMATION_SCHEMA.COLUMNS
CREATE OR REPLACE FUNCTION FN_CHGT_TYPE_SQL(
    P_DATA_TYPE VARCHAR, P_LONGUEUR NUMBER, P_PRECISION NUMBER, P_ECHELLE NUMBER, P_PRECISION_DATE NUMBER)
RETURNS VARCHAR
AS
$$
    CASE P_DATA_TYPE
        WHEN 'TEXT'          THEN 'VARCHAR(' || COALESCE(P_LONGUEUR, 16777216) || ')'
        WHEN 'BINARY'        THEN 'BINARY(' || COALESCE(P_LONGUEUR, 8388608) || ')'
        WHEN 'NUMBER'        THEN 'NUMBER(' || COALESCE(P_PRECISION, 38) || ',' || COALESCE(P_ECHELLE, 0) || ')'
        WHEN 'TIMESTAMP_NTZ' THEN 'TIMESTAMP_NTZ(' || COALESCE(P_PRECISION_DATE, 9) || ')'
        WHEN 'TIMESTAMP_LTZ' THEN 'TIMESTAMP_LTZ(' || COALESCE(P_PRECISION_DATE, 9) || ')'
        WHEN 'TIMESTAMP_TZ'  THEN 'TIMESTAMP_TZ(' || COALESCE(P_PRECISION_DATE, 9) || ')'
        WHEN 'TIME'          THEN 'TIME(' || COALESCE(P_PRECISION_DATE, 9) || ')'
        ELSE P_DATA_TYPE
    END
$$;

-- Heure de Paris sans fuseau, utilisée pour toutes les dates des logs
CREATE OR REPLACE FUNCTION FN_CHGT_MAINTENANT()
RETURNS TIMESTAMP_NTZ
AS
$$
    CONVERT_TIMEZONE('Europe/Paris', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ
$$;

-- >>>>>>>>>>>>>>>>>>>> 02_procedure_sp_chgt_convertir_xlsx_en_csv.sql >>>>>>>>>>>>>>>>>>>>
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

-- >>>>>>>>>>>>>>>>>>>> 03_procedure_sp_chgt_preparer_fichier.sql >>>>>>>>>>>>>>>>>>>>
-- =====================================================================
-- 03 - SP_CHGT_PREPARER_FICHIER : lit, contrôle et charge UN fichier en table temporaire
--
-- Appelée par SP_CHARGER_FICHIERS, une fois par fichier, dans la session de l'appelant.
-- Elle ne touche jamais la table finale : elle remplit la table temporaire typée
-- TMP_CHGT_CIBLE (créée par l'orchestrateur, ou ici si la table finale n'existe pas encore).
--
-- Étapes :
--   1. Lecture de la règle (META_CHARGEMENT_FICHIER) et détection du format (extension)
--   2. XLSX : conversion en CSV (SP_CHGT_CONVERTIR_XLSX_EN_CSV) ; CSV : lecture directe
--   3. COPY INTO brut : toutes les lignes, tous les champs en texte (TMP_CHGT_BRUT)
--   4. Contrôles de lecture : lignes rejetées, en-tête présent, fichier vide, lignes vides
--   5. Contrôles de structure : en-tête vs colonnes de la table (manquante, en plus, doublon,
--      ordre), nombre de champs par ligne
--   6. Table absente : définition de la structure à partir du fichier
--   7. Contrôles de données : type, longueur, NULL interdit (un seul passage sur le fichier)
--   8. Insertion des lignes converties dans TMP_CHGT_CIBLE
--   9. Journalisation : LOG_CHARGEMENT_FICHIER (statut VALIDE ou ERREUR) et LOG_CHARGEMENT_ERREUR
--
-- Tables de session utilisées (TEMPORARY, dans ED_UPLOADS) :
--   TMP_CHGT_COLONNES_CIBLE (préparée par l'orchestrateur), TMP_CHGT_CIBLE,
--   TMP_CHGT_BRUT, TMP_CHGT_COLONNES_FICHIER, TMP_CHGT_MAPPING, TMP_CHGT_INFERENCE, TMP_CHGT_ANOMALIES
-- Sortie : VARIANT {statut, nb_lignes_fichier, nb_lignes_table_temporaire, nb_erreurs, nb_avertissements}
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA ED_UPLOADS;
CREATE OR REPLACE PROCEDURE SP_CHGT_PREPARER_FICHIER(
    P_ID_EXECUTION VARCHAR,
    P_ID_REGLE     NUMBER,
    P_STAGE        VARCHAR,   -- BD.SCHEMA.STAGE (sans @)
    P_FICHIER      VARCHAR,   -- chemin relatif au stage
    P_TABLE_CIBLE  VARCHAR    -- BD.SCHEMA.TABLE (pour les logs)
)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    e_bloquant EXCEPTION (-20101, 'Fichier en erreur : voir LOG_CHARGEMENT_ERREUR');

    -- Règle
    v_format_regle      VARCHAR;
    v_sep               VARCHAR;
    v_encl              VARCHAR;
    v_encodage          VARCHAR;
    v_avec_entete       BOOLEAN;
    v_nb_ignore         INTEGER;
    v_feuille           VARCHAR;
    v_trim              BOOLEAN;
    v_valeurs_null      VARCHAR;
    v_sep_dec           VARCHAR;
    v_fmt_date          VARCHAR;
    v_fmt_ts            VARCHAR;
    v_mode              VARCHAR;
    v_typage            VARCHAR;
    v_accepte_vide      BOOLEAN;
    v_seuil_rejet       NUMBER(10,4);   -- % de lignes écartées toléré (défaut 5)
    v_config_ko         VARCHAR;   -- règle mal renseignée : liste des problèmes (NULL = règle correcte)

    -- Lecture
    v_ext               VARCHAR;
    v_format            VARCHAR;
    v_stage_lu          VARCHAR;
    v_fichier_lu        VARCHAR;
    v_chemin_source     VARCHAR;
    v_chemin_csv        VARCHAR;
    v_fichier_converti  VARCHAR;
    v_res_conv          VARIANT;
    v_k                 INTEGER;
    v_k_ok              BOOLEAN DEFAULT FALSE;
    v_ff                VARCHAR;
    v_cols              VARCHAR;
    v_def               VARCHAR;
    v_sel               VARCHAR;
    v_sql               VARCHAR;
    v_union             VARCHAR;
    v_qid_copy          VARCHAR;
    v_statut_copy       VARCHAR;
    v_lignes_lues       INTEGER DEFAULT 0;
    v_lignes_rejetees   INTEGER DEFAULT 0;
    v_premiere_erreur   VARCHAR;
    v_ligne_erreur      INTEGER;
    v_echec             BOOLEAN DEFAULT FALSE;
    v_err               VARCHAR;

    -- Compteurs
    v_nb_lignes_fichier INTEGER;
    v_nb_lignes_vides   INTEGER DEFAULT 0;
    v_nb_donnees        INTEGER DEFAULT 0;
    v_nb_col_fichier    INTEGER;
    v_nb_col_min        INTEGER;
    v_nb_col_table      INTEGER;
    v_nb_temp           INTEGER DEFAULT 0;
    v_n                 INTEGER;
    v_nb_erreurs        INTEGER DEFAULT 0;
    v_nb_avert          INTEGER DEFAULT 0;
    v_nb_mal_formees    INTEGER DEFAULT 0;   -- lignes au mauvais nombre de champs, écartées
    v_nb_invalides      INTEGER DEFAULT 0;   -- lignes avec une valeur incompatible avec la table, écartées
    v_nb_ecartees       INTEGER DEFAULT 0;   -- total des lignes non chargées (illisibles + mal formées + invalides)
    v_cond              VARCHAR;
    v_statut            VARCHAR;
    v_message           VARCHAR;
    v_message_avert     VARCHAR;

    -- Expressions de conversion (gabarits : {v} = valeur, {f} = fonction)
    v_filtre            VARCHAR;
    v_liste_null        VARCHAR;
    v_tpl_src           VARCHAR;
    v_tpl_num           VARCHAR;
    v_tpl_date          VARCHAR;
    v_tpl_ts            VARCHAR;
    v_ins_cols          VARCHAR;
    v_ins_vals          VARCHAR;
    v_tech_cols         VARCHAR;
    v_tech_vals         VARCHAR;
    v_nom_court         VARCHAR;
    v_max_pos           INTEGER;
    v_j                 INTEGER;
    v_item              VARCHAR;
    v_lit               VARCHAR;
BEGIN
    CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_ANOMALIES (
        NIVEAU VARCHAR, CODE_ANOMALIE VARCHAR, COLONNE VARCHAR, NB_LIGNES NUMBER,
        NUMERO_LIGNE NUMBER, EXEMPLE_VALEUR VARCHAR, MESSAGE VARCHAR);

    -- -----------------------------------------------------------------
    -- 1. Règle et format
    -- -----------------------------------------------------------------
    -- Colonnes de la règle + OPTIONS (JSON, clés lues sans tenir compte de la casse), valeurs par défaut
    -- appliquées ici. Les valeurs illisibles et les clés inconnues sont listées dans v_config_ko.
    SELECT UPPER(COALESCE(o.OPT:format::VARCHAR, 'AUTO')),
           IFF(UPPER(TRIM(r.SEPARATEUR)) IN ('TAB', '\\T'), CHR(9), COALESCE(NULLIF(r.SEPARATEUR, ''), ';')),
           IFF(o.OPT:delimiteur_texte IS NULL, '"', NULLIF(o.OPT:delimiteur_texte::VARCHAR, '')),
           COALESCE(NULLIF(o.OPT:encodage::VARCHAR, ''), 'UTF8'),
           COALESCE(r.LIGNE_ENTETE, 1) > 0,
           IFF(COALESCE(r.LIGNE_ENTETE, 1) > 0, COALESCE(r.LIGNE_ENTETE, 1),
               COALESCE(TRY_TO_NUMBER(o.OPT:lignes_a_ignorer::VARCHAR), 0)),
           NULLIF(TRIM(r.FEUILLE_XLSX), ''),
           COALESCE(TRY_TO_BOOLEAN(o.OPT:supprimer_espaces::VARCHAR), TRUE),
           COALESCE(o.OPT:valeurs_null::VARCHAR, ''),
           COALESCE(NULLIF(o.OPT:separateur_decimal::VARCHAR, ''), '.'),
           UPPER(COALESCE(NULLIF(o.OPT:format_date::VARCHAR, ''), 'AUTO')),
           UPPER(COALESCE(NULLIF(o.OPT:format_timestamp::VARCHAR, ''), 'AUTO')),
           UPPER(COALESCE(r.MODE_CHARGEMENT, 'OVERWRITE')),
           UPPER(COALESCE(NULLIF(o.OPT:typage_creation::VARCHAR, ''), 'VARCHAR')),
           COALESCE(TRY_TO_BOOLEAN(o.OPT:accepter_fichier_vide::VARCHAR), FALSE),
           COALESCE(TRY_TO_NUMBER(o.OPT:seuil_lignes_rejetees::VARCHAR, 10, 4), 5),   -- % des lignes de données, défaut 5 %
           -- Problèmes de configuration, séparés par ' ; ' (NULL si aucun)
           NULLIF(ARRAY_TO_STRING(ARRAY_CONSTRUCT_COMPACT(
               IFF(r.OPTIONS IS NOT NULL AND NOT IS_OBJECT(r.OPTIONS), 'OPTIONS doit etre un objet JSON {...}', NULL),
               IFF(o.INCONNUES IS NOT NULL, 'cle(s) OPTIONS inconnue(s) : ' || o.INCONNUES, NULL),
               IFF(COALESCE(r.LIGNE_ENTETE, 1) < 0, 'LIGNE_ENTETE doit etre >= 0', NULL),
               IFF(LENGTH(IFF(UPPER(TRIM(r.SEPARATEUR)) IN ('TAB', '\\T'), CHR(9), COALESCE(NULLIF(r.SEPARATEUR, ''), ';'))) <> 1,
                   'SEPARATEUR doit etre un seul caractere ou TAB', NULL),
               IFF(UPPER(COALESCE(r.MODE_CHARGEMENT, 'OVERWRITE')) NOT IN ('OVERWRITE', 'APPEND'),
                   'MODE_CHARGEMENT doit etre OVERWRITE ou APPEND', NULL),
               IFF(UPPER(COALESCE(o.OPT:format::VARCHAR, 'AUTO')) NOT IN ('AUTO', 'CSV', 'XLSX'),
                   'options.format doit etre AUTO, CSV ou XLSX', NULL),
               IFF(UPPER(COALESCE(NULLIF(o.OPT:typage_creation::VARCHAR, ''), 'VARCHAR')) NOT IN ('VARCHAR', 'INFERE'),
                   'options.typage_creation doit etre VARCHAR ou INFERE', NULL),
               IFF(COALESCE(NULLIF(o.OPT:separateur_decimal::VARCHAR, ''), '.') NOT IN ('.', ','),
                   'options.separateur_decimal doit etre . ou ,', NULL),
               IFF(LENGTH(COALESCE(o.OPT:delimiteur_texte::VARCHAR, '"')) > 1,
                   'options.delimiteur_texte doit etre un seul caractere ou vide', NULL),
               IFF(o.OPT:supprimer_espaces IS NOT NULL AND TRY_TO_BOOLEAN(o.OPT:supprimer_espaces::VARCHAR) IS NULL,
                   'options.supprimer_espaces doit etre true ou false', NULL),
               IFF(o.OPT:accepter_fichier_vide IS NOT NULL AND TRY_TO_BOOLEAN(o.OPT:accepter_fichier_vide::VARCHAR) IS NULL,
                   'options.accepter_fichier_vide doit etre true ou false', NULL),
               IFF(o.OPT:seuil_lignes_rejetees IS NOT NULL
                   AND COALESCE(TRY_TO_NUMBER(o.OPT:seuil_lignes_rejetees::VARCHAR, 10, 4) NOT BETWEEN 0 AND 100, TRUE),
                   'options.seuil_lignes_rejetees doit etre un pourcentage entre 0 et 100', NULL),
               IFF(o.OPT:lignes_a_ignorer IS NOT NULL AND TRY_TO_NUMBER(o.OPT:lignes_a_ignorer::VARCHAR) IS NULL,
                   'options.lignes_a_ignorer doit etre un nombre', NULL),
               IFF(o.OPT:lignes_a_ignorer IS NOT NULL AND COALESCE(r.LIGNE_ENTETE, 1) > 0,
                   'options.lignes_a_ignorer ne sert que sans en-tete (LIGNE_ENTETE = 0) : avec en-tete, LIGNE_ENTETE suffit', NULL)
           ), ' ; '), '')
      INTO :v_format_regle, :v_sep, :v_encl, :v_encodage, :v_avec_entete, :v_nb_ignore, :v_feuille,
           :v_trim, :v_valeurs_null, :v_sep_dec, :v_fmt_date, :v_fmt_ts, :v_mode, :v_typage,
           :v_accepte_vide, :v_seuil_rejet, :v_config_ko
      FROM ED_UPLOADS.META_CHARGEMENT_FICHIER r,
           (SELECT COALESCE(OBJECT_AGG(LOWER(f.KEY), f.VALUE), OBJECT_CONSTRUCT()) AS OPT,
                   NULLIF(LISTAGG(IFF(LOWER(f.KEY) IN ('encodage', 'delimiteur_texte', 'valeurs_null', 'separateur_decimal',
                                                'format_date', 'format_timestamp', 'supprimer_espaces', 'lignes_a_ignorer',
                                                'accepter_fichier_vide', 'seuil_lignes_rejetees', 'typage_creation', 'format'),
                               NULL, f.KEY), ', '), '') AS INCONNUES   -- LISTAGG sans ligne ou sans clé inconnue = '' et non NULL
              FROM ED_UPLOADS.META_CHARGEMENT_FICHIER r2,
                   LATERAL FLATTEN(INPUT => r2.OPTIONS) f
             WHERE r2.ID_REGLE = :P_ID_REGLE
               AND IS_OBJECT(r2.OPTIONS)) o
     WHERE r.ID_REGLE = :P_ID_REGLE;

    SELECT LOWER(REGEXP_SUBSTR(:P_FICHIER, '[.]([A-Za-z0-9]+)$', 1, 1, 'e', 1)),
           REGEXP_SUBSTR(:P_FICHIER, '[^/]+$')
      INTO :v_ext, :v_nom_court;
    v_format := CASE
                    WHEN (v_format_regle IN ('CSV', 'XLSX')) THEN v_format_regle
                    WHEN (v_ext IN ('xlsx', 'xlsm')) THEN 'XLSX'
                    WHEN (v_ext = 'xls') THEN 'XLS'
                    ELSE 'CSV'
                END;

    INSERT INTO ED_UPLOADS.LOG_CHARGEMENT_FICHIER
        (ID_EXECUTION, ID_REGLE, STAGE, NOM_FICHIER, FORMAT_FICHIER, TABLE_CIBLE, MODE_CHARGEMENT,
         STATUT, NB_ERREURS, NB_AVERTISSEMENTS, TABLE_CREEE, DT_DEBUT)
    SELECT :P_ID_EXECUTION, :P_ID_REGLE, :P_STAGE, :P_FICHIER, :v_format, :P_TABLE_CIBLE, :v_mode,
           'EN_COURS', 0, 0, FALSE, ED_UPLOADS.FN_CHGT_MAINTENANT();

    BEGIN
        IF (v_config_ko IS NOT NULL) THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, MESSAGE)
            SELECT 'ERREUR', 'CONFIG_INVALIDE', 'Regle ' || :P_ID_REGLE || ' de META_CHARGEMENT_FICHIER : ' || :v_config_ko;
            RAISE e_bloquant;
        END IF;
        IF (v_format = 'XLS') THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, MESSAGE)
            VALUES ('ERREUR', 'FORMAT_NON_SUPPORTE',
                    'Format XLS (Excel 97-2003) non pris en charge : enregistrer le fichier en XLSX ou CSV');
            RAISE e_bloquant;
        END IF;

        -- -------------------------------------------------------------
        -- 2. XLSX -> CSV
        -- -------------------------------------------------------------
        v_stage_lu   := P_STAGE;
        v_fichier_lu := P_FICHIER;
        IF (v_format = 'XLSX') THEN
            -- CSV écrit dans un sous-dossier temporaire du stage source, supprimé en fin d'appel
            -- par SP_CHARGER_FICHIERS (le rôle doit avoir le droit d'écrire sur ce stage)
            v_stage_lu      := P_STAGE;
            v_fichier_lu    := '_conversion_chgt/' || P_ID_EXECUTION || '/' || P_FICHIER || '.csv';
            v_chemin_source := '@' || P_STAGE || '/' || P_FICHIER;
            v_chemin_csv    := '@' || v_stage_lu || '/' || v_fichier_lu;
            BEGIN
                CALL ED_UPLOADS.SP_CHGT_CONVERTIR_XLSX_EN_CSV(:v_chemin_source, :v_chemin_csv, :v_feuille);
                SELECT $1 INTO :v_res_conv FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
            EXCEPTION
                WHEN OTHER THEN
                    v_echec := TRUE;
                    v_err   := SQLERRM;
            END;
            IF (v_echec) THEN
                INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, MESSAGE)
                SELECT 'ERREUR', 'CONVERSION_XLSX', 'Conversion XLSX -> CSV en echec : ' || :v_err;
                RAISE e_bloquant;
            END IF;
            v_fichier_converti := v_chemin_csv;
            -- format fixe du CSV produit par la conversion
            v_sep      := ',';
            v_encl     := '"';
            v_encodage := 'UTF8';
        END IF;

        -- -------------------------------------------------------------
        -- 3. Chargement brut : toutes les lignes (titres et en-tête compris), champs en texte.
        --    EMPTY_FIELD_AS_NULL = FALSE : champ vide = '', champ absent = NULL
        --    => le nombre de champs de chaque ligne reste mesurable.
        --    K colonnes lues ; si la colonne K est remplie, le fichier en a plus : on relit avec K x 4.
        -- -------------------------------------------------------------
        SELECT 'TYPE = CSV FIELD_DELIMITER = ' || ED_UPLOADS.FN_CHGT_LITTERAL(:v_sep)
            || ' FIELD_OPTIONALLY_ENCLOSED_BY = ' || IFF(:v_encl IS NULL, 'NONE', ED_UPLOADS.FN_CHGT_LITTERAL(:v_encl))
            || ' SKIP_HEADER = 0 EMPTY_FIELD_AS_NULL = FALSE NULL_IF = () ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE'
            || ' ESCAPE = NONE ESCAPE_UNENCLOSED_FIELD = NONE TRIM_SPACE = ' || IFF(:v_trim, 'TRUE', 'FALSE')
            || ' ENCODING = ' || ED_UPLOADS.FN_CHGT_LITTERAL(:v_encodage)
          INTO :v_ff;

        SELECT GREATEST(COALESCE(COUNT_IF(NOT TECHNIQUE), 0) + 20, 50) INTO :v_k
          FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE;
        v_k := COALESCE(v_k, 50);

        WHILE (NOT v_k_ok) DO
            -- Listes C1..Ck construites par une boucle (la version FLATTEN(ARRAY_GENERATE_RANGE(1, :v_k + 1))
            -- renvoyait une liste vide sur Snowflake : CREATE TABLE ... BOOLEAN, ) en erreur)
            v_cols := '';
            v_def  := '';
            v_sel  := '';
            FOR i IN 1 TO v_k DO
                v_cols := v_cols || IFF(i > 1, ', ', '') || 'C' || i;
                v_def  := v_def  || IFF(i > 1, ', ', '') || 'C' || i || ' VARCHAR';
                v_sel  := v_sel  || IFF(i > 1, ', ', '') || 't.$' || i;
            END FOR;

            v_sql := 'CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_BRUT '
                  || '(NUM_LIGNE NUMBER, NB_CHAMPS NUMBER, EST_VIDE BOOLEAN, EST_REJETEE BOOLEAN, ' || v_def || ')';
            EXECUTE IMMEDIATE :v_sql;

            SELECT 'COPY INTO ED_UPLOADS.TMP_CHGT_BRUT (NUM_LIGNE, ' || :v_cols || ') '
                || 'FROM (SELECT METADATA$FILE_ROW_NUMBER, ' || :v_sel || ' FROM @' || :v_stage_lu || ' t) '
                || 'FILES = (' || ED_UPLOADS.FN_CHGT_LITTERAL(:v_fichier_lu) || ') '
                || 'FILE_FORMAT = (' || :v_ff || ') ON_ERROR = CONTINUE FORCE = TRUE'
              INTO :v_sql;

            v_echec := FALSE;
            BEGIN
                EXECUTE IMMEDIATE :v_sql;
                v_qid_copy := LAST_QUERY_ID();
                SELECT "status", "rows_parsed", "errors_seen", "first_error", "first_error_line"
                  INTO :v_statut_copy, :v_lignes_lues, :v_lignes_rejetees, :v_premiere_erreur, :v_ligne_erreur
                  FROM TABLE(RESULT_SCAN(:v_qid_copy))
                 LIMIT 1;
            EXCEPTION
                WHEN OTHER THEN
                    v_echec := TRUE;
                    v_err   := SQLERRM;
            END;
            IF (v_echec) THEN
                INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, MESSAGE)
                SELECT 'ERREUR', 'LECTURE_FICHIER',
                       'Lecture du fichier impossible (absent du stage, vide ou format illisible) : ' || :v_err;
                RAISE e_bloquant;
            END IF;

            v_sql := 'SELECT COUNT(*) FROM ED_UPLOADS.TMP_CHGT_BRUT WHERE C' || v_k || ' IS NOT NULL';
            EXECUTE IMMEDIATE :v_sql;
            SELECT $1 INTO :v_n FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
            IF (v_n = 0) THEN
                v_k_ok := TRUE;
            ELSEIF (v_k >= 3200) THEN
                INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, MESSAGE)
                SELECT 'ERREUR', 'TROP_DE_COLONNES', 'Plus de ' || :v_k || ' champs sur une ligne : separateur probablement errone';
                RAISE e_bloquant;
            ELSE
                v_k := v_k * 4;
            END IF;
        END WHILE;

        v_sql := 'UPDATE ED_UPLOADS.TMP_CHGT_BRUT SET NB_CHAMPS = ARRAY_SIZE(ARRAY_CONSTRUCT_COMPACT(' || v_cols || ')), '
              || 'EST_VIDE = (ARRAY_TO_STRING(ARRAY_CONSTRUCT_COMPACT(' || v_cols || '), '''') = ''''), '
              || 'EST_REJETEE = FALSE';
        EXECUTE IMMEDIATE :v_sql;

        -- -------------------------------------------------------------
        -- 4. Contrôles de lecture
        -- -------------------------------------------------------------
        v_nb_lignes_fichier := GREATEST(COALESCE(v_lignes_lues, 0) - v_nb_ignore, 0);
        SELECT COUNT_IF(NUM_LIGNE > :v_nb_ignore AND EST_VIDE),
               COUNT_IF(NUM_LIGNE > :v_nb_ignore AND NOT EST_VIDE)
          INTO :v_nb_lignes_vides, :v_nb_donnees
          FROM ED_UPLOADS.TMP_CHGT_BRUT;
        -- Lignes de données retenues : les lignes écartées (EST_REJETEE) sortent du filtre au fil des contrôles
        v_filtre := 'b.NUM_LIGNE > ' || v_nb_ignore || ' AND NOT b.EST_VIDE AND NOT b.EST_REJETEE';

        IF (v_lignes_rejetees > 0) THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES
                (NIVEAU, CODE_ANOMALIE, NB_LIGNES, NUMERO_LIGNE, MESSAGE)
            SELECT 'AVERTISSEMENT', 'LIGNES_REJETEES',
                   :v_lignes_rejetees, :v_ligne_erreur,
                   'Lignes illisibles, ecartees (non chargees). Premiere erreur : ' || COALESCE(:v_premiere_erreur, '');
        END IF;

        IF (v_avec_entete) THEN
            SELECT COUNT(*) INTO :v_n FROM ED_UPLOADS.TMP_CHGT_BRUT WHERE NUM_LIGNE = :v_nb_ignore;
            IF (v_n = 0) THEN
                INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, NUMERO_LIGNE, MESSAGE)
                SELECT 'ERREUR', 'ENTETE_ABSENTE', :v_nb_ignore,
                       'Ligne d''en-tete ' || :v_nb_ignore || ' absente : fichier vide ou plus court que LIGNE_ENTETE';
                RAISE e_bloquant;
            END IF;
        END IF;

        IF (v_nb_donnees = 0 AND COALESCE(v_lignes_rejetees, 0) > 0) THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, NB_LIGNES, MESSAGE)
            SELECT 'ERREUR', 'TOUTES_LIGNES_ECARTEES', :v_lignes_rejetees,
                   'Aucune ligne lisible : toutes les lignes sont ecartees, fichier refuse pour ne pas vider la table';
            RAISE e_bloquant;
        END IF;

        IF (v_nb_donnees = 0) THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, NB_LIGNES, MESSAGE)
            SELECT IFF(:v_accepte_vide, 'AVERTISSEMENT', 'ERREUR'), 'FICHIER_VIDE', 0,
                   IFF(:v_accepte_vide,
                       'Aucune ligne de donnees : fichier accepte (options.accepter_fichier_vide = true)',
                       'Aucune ligne de donnees : fichier refuse pour ne pas vider la table (options.accepter_fichier_vide = false)');
            IF (NOT v_accepte_vide) THEN
                RAISE e_bloquant;
            END IF;
        END IF;

        IF (v_nb_lignes_vides > 0) THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, NB_LIGNES, NUMERO_LIGNE, MESSAGE)
            SELECT 'AVERTISSEMENT', 'LIGNES_VIDES', COUNT(*), MIN(NUM_LIGNE), 'Lignes sans aucune valeur, non chargees'
              FROM ED_UPLOADS.TMP_CHGT_BRUT
             WHERE NUM_LIGNE > :v_nb_ignore AND EST_VIDE;
        END IF;

        -- -------------------------------------------------------------
        -- 5. Colonnes du fichier
        --    Avec en-tête : noms lus sur la ligne LIGNE_ENTETE, normalisés.
        --    Sans en-tête : positions 1..N, N = nombre de champs le plus fréquent.
        -- -------------------------------------------------------------
        IF (v_avec_entete) THEN
            v_sql := 'CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER AS '
                  || 'SELECT f.INDEX + 1 AS POS_FICHIER, f.VALUE::VARCHAR AS NOM_BRUT, '
                  || 'ED_UPLOADS.FN_CHGT_NORMALISER_NOM(f.VALUE::VARCHAR) AS NOM_NORMALISE '
                  || 'FROM ED_UPLOADS.TMP_CHGT_BRUT b, LATERAL FLATTEN(INPUT => ARRAY_CONSTRUCT_COMPACT(' || v_cols || ')) f '
                  || 'WHERE b.NUM_LIGNE = ' || v_nb_ignore;
            EXECUTE IMMEDIATE :v_sql;
            SELECT COUNT(*), MAX(IFF(NOM_NORMALISE IS NOT NULL, POS_FICHIER, NULL))
              INTO :v_nb_col_fichier, :v_nb_col_min
              FROM ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER;
            IF (v_nb_col_min IS NULL) THEN
                INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, NUMERO_LIGNE, MESSAGE)
                SELECT 'ERREUR', 'ENTETE_ABSENTE', :v_nb_ignore, 'La ligne d''en-tete ne contient aucun nom de colonne';
                RAISE e_bloquant;
            END IF;
        ELSE
            SELECT MODE(NB_CHAMPS) INTO :v_nb_col_fichier
              FROM ED_UPLOADS.TMP_CHGT_BRUT
             WHERE NUM_LIGNE > :v_nb_ignore AND NOT EST_VIDE;
            v_nb_col_fichier := COALESCE(v_nb_col_fichier, 0);
            v_nb_col_min     := v_nb_col_fichier;
            -- Colonnes COL_001..COL_N construites par une boucle (pas de FLATTEN(ARRAY_GENERATE_RANGE(1, :n)),
            -- qui a renvoyé une liste vide sur Snowflake pour les colonnes C1..Ck)
            CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER
                (POS_FICHIER NUMBER, NOM_BRUT VARCHAR, NOM_NORMALISE VARCHAR);
            IF (v_nb_col_fichier > 0) THEN
                v_sql := '';
                FOR i IN 1 TO v_nb_col_fichier DO
                    v_sql := v_sql || IFF(i > 1, ', ', '') || '(' || i || ', NULL, ''COL_' || LPAD(i, 3, '0') || ''')';
                END FOR;
                v_sql := 'INSERT INTO ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER (POS_FICHIER, NOM_BRUT, NOM_NORMALISE) VALUES ' || v_sql;
                EXECUTE IMMEDIATE :v_sql;
            END IF;
        END IF;

        -- Noms en double dans l'en-tête
        INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, COLONNE, NUMERO_LIGNE, EXEMPLE_VALEUR, MESSAGE)
        SELECT 'ERREUR', 'ENTETE_DOUBLON', NOM_NORMALISE, :v_nb_ignore, LISTAGG(NOM_BRUT, ' | '),
               'Colonne presente ' || COUNT(*) || ' fois dans l''en-tete (positions ' || LISTAGG(POS_FICHIER, ', ') || ')'
          FROM ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER
         WHERE NOM_NORMALISE IS NOT NULL
         GROUP BY NOM_NORMALISE
        HAVING COUNT(*) > 1;

        -- Colonnes sans nom en fin d'en-tête (séparateur final) : ignorées, avertissement si elles ont des données
        SELECT LISTAGG(
                   'SELECT ''AVERTISSEMENT'', ''COLONNE_SANS_NOM'', ''position ' || POS_FICHIER || ''', COUNT(*), MIN(b.NUM_LIGNE), '
                || 'LEFT(MIN(b.C' || POS_FICHIER || '), 200), ''Colonne sans nom dans l''''en-tete : valeurs ignorees'' '
                || 'FROM ED_UPLOADS.TMP_CHGT_BRUT b WHERE ' || :v_filtre
                || ' AND NULLIF(b.C' || POS_FICHIER || ', '''') IS NOT NULL HAVING COUNT(*) > 0', ' UNION ALL ')
          INTO :v_union
          FROM ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER
         WHERE NOM_NORMALISE IS NULL AND :v_avec_entete;
        v_union := NULLIF(v_union, '');   -- LISTAGG sans ligne renvoie '' et non NULL
        IF (v_union IS NOT NULL) THEN
            v_sql := 'INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES '
                  || '(NIVEAU, CODE_ANOMALIE, COLONNE, NB_LIGNES, NUMERO_LIGNE, EXEMPLE_VALEUR, MESSAGE) ' || v_union;
            EXECUTE IMMEDIATE :v_sql;
        END IF;

        -- Lignes dont le nombre de champs ne correspond pas à l'en-tête (décalage de colonnes) :
        -- écartées, le reste du fichier est chargé (avertissement)
        IF (v_nb_donnees > 0) THEN
            UPDATE ED_UPLOADS.TMP_CHGT_BRUT
               SET EST_REJETEE = TRUE
             WHERE NUM_LIGNE > :v_nb_ignore AND NOT EST_VIDE
               AND NB_CHAMPS NOT BETWEEN :v_nb_col_min AND :v_nb_col_fichier;
            SELECT COUNT_IF(EST_REJETEE) INTO :v_nb_mal_formees FROM ED_UPLOADS.TMP_CHGT_BRUT;
            v_nb_mal_formees := COALESCE(v_nb_mal_formees, 0);
            IF (v_nb_mal_formees > 0) THEN
                INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, NB_LIGNES, NUMERO_LIGNE, EXEMPLE_VALEUR, MESSAGE)
                SELECT 'AVERTISSEMENT', 'LIGNES_MAL_FORMEES', COUNT(*), MIN(NUM_LIGNE), 'nb champs = ' || MIN(NB_CHAMPS) || ' a ' || MAX(NB_CHAMPS),
                       'Lignes ecartees : nombre de champs different de l''en-tete (' || :v_nb_col_fichier || ' attendus)'
                  FROM ED_UPLOADS.TMP_CHGT_BRUT
                 WHERE EST_REJETEE;
            END IF;
        END IF;

        SELECT COUNT_IF(NIVEAU = 'ERREUR') INTO :v_n FROM ED_UPLOADS.TMP_CHGT_ANOMALIES;
        IF (v_n > 0) THEN
            RAISE e_bloquant;
        END IF;

        -- -------------------------------------------------------------
        -- Gabarits de conversion texte -> type
        -- -------------------------------------------------------------
        -- Valeurs lues comme NULL (options.valeurs_null, séparées par |) -> 'v1', 'v2'...
        -- Boucle plutôt que SPLIT_TO_TABLE(:variable), même piège que pour les colonnes C1..Ck.
        v_liste_null := '';
        SELECT ARRAY_SIZE(SPLIT(:v_valeurs_null, '|')) INTO :v_n;
        v_n := COALESCE(v_n, 0);
        FOR i IN 1 TO v_n DO
            v_j := i - 1;
            SELECT TRIM(GET(SPLIT(:v_valeurs_null, '|'), :v_j)::VARCHAR) INTO :v_item;
            IF (COALESCE(v_item, '') <> '') THEN
                SELECT ED_UPLOADS.FN_CHGT_LITTERAL(:v_item) INTO :v_lit;
                v_liste_null := v_liste_null || IFF(v_liste_null = '', '', ', ') || v_lit;
            END IF;
        END FOR;

        v_tpl_src := IFF(v_liste_null = '',
                         'NULLIF({v}, '''')',
                         'IFF({v} IN (' || v_liste_null || '), NULL, NULLIF({v}, ''''))');
        v_tpl_num := IFF(v_sep_dec = ',',
                         'REPLACE(REPLACE(REPLACE({v}, '' '', ''''), CHR(160), ''''), '','', ''.'')',
                         'REPLACE(REPLACE({v}, '' '', ''''), CHR(160), '''')');
        -- Format AUTO : une valeur composée uniquement de chiffres n'est pas prise pour une date
        -- (Snowflake la lirait comme un nombre de secondes depuis 1970).
        SELECT CASE
                   WHEN :v_fmt_date = 'AUTO'
                       THEN 'IFF(REGEXP_LIKE({v}, ''[0-9]+''), NULL, TRY_TO_DATE({v}))'
                   WHEN :v_format = 'XLSX'
                       THEN 'COALESCE(TRY_TO_DATE({v}, ' || ED_UPLOADS.FN_CHGT_LITTERAL(:v_fmt_date)
                         || '), IFF(REGEXP_LIKE({v}, ''[0-9]+''), NULL, TRY_TO_DATE({v})))'
                   ELSE 'TRY_TO_DATE({v}, ' || ED_UPLOADS.FN_CHGT_LITTERAL(:v_fmt_date) || ')'
               END,
               CASE
                   WHEN :v_fmt_ts = 'AUTO'
                       THEN 'IFF(REGEXP_LIKE({v}, ''[0-9]+''), NULL, {f}({v}))'
                   WHEN :v_format = 'XLSX'
                       THEN 'COALESCE({f}({v}, ' || ED_UPLOADS.FN_CHGT_LITTERAL(:v_fmt_ts)
                         || '), IFF(REGEXP_LIKE({v}, ''[0-9]+''), NULL, {f}({v})))'
                   ELSE '{f}({v}, ' || ED_UPLOADS.FN_CHGT_LITTERAL(:v_fmt_ts) || ')'
               END
          INTO :v_tpl_date, :v_tpl_ts;

        -- -------------------------------------------------------------
        -- 6. Table finale absente (aucune structure connue) : structure définie par ce fichier
        --    Noms : en-tête normalisé (ou COL_001...). Types : VARCHAR, ou déduits (options.typage_creation = INFERE).
        -- -------------------------------------------------------------
        SELECT COUNT(*) INTO :v_n FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE;
        IF (v_n = 0) THEN
            CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_INFERENCE
                (POS NUMBER, TYPE_BASE VARCHAR, TYPE_SQL VARCHAR, ECH NUMBER);

            v_union := NULL;
            IF (v_typage = 'INFERE' AND v_nb_donnees > 0) THEN
                SELECT LISTAGG(
                           'SELECT ' || POS_FICHIER || ' AS POS, COUNT(s) AS NB, '
                        || 'COUNT_IF(REGEXP_LIKE(n, ''-?[0-9]{1,18}'') AND NOT REGEXP_LIKE(n, ''-?0[0-9].*'')) AS NB_ENT, '
                        || 'COUNT_IF(REGEXP_LIKE(n, ''-?[0-9]{1,25}[.][0-9]{1,12}'') AND NOT REGEXP_LIKE(n, ''-?0[0-9].*'')) AS NB_DEC, '
                        || 'MAX(LENGTH(REGEXP_SUBSTR(n, ''[.]([0-9]+)$'', 1, 1, ''e'', 1))) AS ECH, '
                        || 'COUNT_IF(NOT CONTAINS(s, '':'') AND d IS NOT NULL) AS NB_DATE, '
                        || 'COUNT_IF(t IS NOT NULL) AS NB_TS, '
                        || 'COUNT_IF(UPPER(s) IN (''TRUE'', ''FALSE'')) AS NB_BOOL '
                        || 'FROM (SELECT x.s, ' || REPLACE(:v_tpl_num, '{v}', 'x.s') || ' AS n, '
                        || REPLACE(:v_tpl_date, '{v}', 'x.s') || ' AS d, '
                        || REPLACE(REPLACE(:v_tpl_ts, '{v}', 'x.s'), '{f}', 'TRY_TO_TIMESTAMP_NTZ') || ' AS t '
                        || 'FROM (SELECT ' || REPLACE(:v_tpl_src, '{v}', 'b.C' || POS_FICHIER) || ' AS s '
                        || 'FROM ED_UPLOADS.TMP_CHGT_BRUT b WHERE ' || :v_filtre || ') x)',
                           ' UNION ALL ')
                  INTO :v_union
                  FROM ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER
                 WHERE (NOM_NORMALISE IS NOT NULL) AND POS_FICHIER <= :v_nb_col_min;
                v_union := NULLIF(v_union, '');   -- LISTAGG sans ligne renvoie '' et non NULL
            END IF;

            IF (v_typage = 'INFERE' AND v_nb_donnees > 0 AND v_union IS NOT NULL) THEN
                v_sql := 'INSERT INTO ED_UPLOADS.TMP_CHGT_INFERENCE (POS, TYPE_BASE, TYPE_SQL, ECH) '
                      || 'SELECT POS, '
                      || 'CASE WHEN NB = 0 THEN ''TEXT'' WHEN NB_ENT + NB_DEC = NB THEN ''NUMBER'' WHEN NB_DATE = NB THEN ''DATE'' '
                      || 'WHEN NB_TS = NB THEN ''TIMESTAMP_NTZ'' WHEN NB_BOOL = NB THEN ''BOOLEAN'' ELSE ''TEXT'' END, '
                      || 'CASE WHEN NB = 0 THEN ''VARCHAR'' WHEN NB_ENT = NB THEN ''NUMBER(38,0)'' '
                      || 'WHEN NB_ENT + NB_DEC = NB THEN ''NUMBER(38,'' || LEAST(COALESCE(ECH, 0), 12) || '')'' '
                      || 'WHEN NB_DATE = NB THEN ''DATE'' WHEN NB_TS = NB THEN ''TIMESTAMP_NTZ(9)'' '
                      || 'WHEN NB_BOOL = NB THEN ''BOOLEAN'' ELSE ''VARCHAR'' END, '
                      || 'IFF(NB_ENT = NB, 0, LEAST(COALESCE(ECH, 0), 12)) '
                      || 'FROM (' || v_union || ')';
                EXECUTE IMMEDIATE :v_sql;
            END IF;

            INSERT INTO ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE
                (POSITION, NOM_COLONNE, NOM_NORMALISE, TYPE_BASE, TYPE_SQL, LONGUEUR_MAX, NUM_PRECISION, NUM_SCALE,
                 NULLABLE, OBLIGATOIRE, TECHNIQUE, ALIMENTEE)
            SELECT ROW_NUMBER() OVER (ORDER BY f.POS_FICHIER), f.NOM_NORMALISE, f.NOM_NORMALISE,
                   COALESCE(i.TYPE_BASE, 'TEXT'), COALESCE(i.TYPE_SQL, 'VARCHAR'), NULL,
                   IFF(i.TYPE_BASE = 'NUMBER', 38, NULL), IFF(i.TYPE_BASE = 'NUMBER', i.ECH, NULL),
                   TRUE, TRUE, FALSE, FALSE
              FROM ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER f
              LEFT JOIN ED_UPLOADS.TMP_CHGT_INFERENCE i ON i.POS = f.POS_FICHIER
             WHERE f.NOM_NORMALISE IS NOT NULL
               AND f.POS_FICHIER <= :v_nb_col_min
               AND f.NOM_NORMALISE NOT IN ('NOM_FICHIER', 'NUM_LIGNE_FICHIER', 'ID_EXECUTION', 'DT_INSERT');

            SELECT COALESCE(MAX(POSITION), 0) INTO :v_max_pos FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE;
            IF (v_max_pos = 0) THEN
                INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, MESSAGE)
                VALUES ('ERREUR', 'STRUCTURE_INDETERMINEE', 'Table absente et aucune colonne lisible dans le fichier pour la creer');
                RAISE e_bloquant;
            END IF;

            -- Table créée : seulement les colonnes du fichier, pas de colonnes techniques
            -- (NOM_FICHIER, NUM_LIGNE_FICHIER, ID_EXECUTION, DT_INSERT restent remplies si une table existante les a)

            SELECT LISTAGG('"' || REPLACE(NOM_COLONNE, '"', '""') || '" ' || TYPE_SQL, ', ') WITHIN GROUP (ORDER BY POSITION)
              INTO :v_def
              FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE;
            v_sql := 'CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_CIBLE (' || v_def || ')';
            EXECUTE IMMEDIATE :v_sql;

            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, MESSAGE)
            SELECT 'INFO', 'STRUCTURE_DEFINIE',
                   'Table absente : structure definie a partir de ce fichier (' || COUNT_IF(NOT TECHNIQUE)
                   || ' colonnes, typage ' || :v_typage || ')'
              FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE;
        END IF;

        SELECT COUNT_IF(NOT TECHNIQUE) INTO :v_nb_col_table FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE;

        -- -------------------------------------------------------------
        -- 5 bis. Correspondance colonnes table <-> colonnes fichier
        --    Avec en-tête : par nom normalisé. Sans en-tête : par position.
        -- -------------------------------------------------------------
        CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_MAPPING AS
            SELECT c.POSITION AS POSITION_CIBLE, c.NOM_COLONNE, c.TYPE_BASE, c.TYPE_SQL, c.LONGUEUR_MAX,
                   c.NUM_PRECISION, c.NUM_SCALE, c.NULLABLE, f.POS_FICHIER,
                   NULL::VARCHAR AS EXPR_SRC, NULL::VARCHAR AS EXPR_CONV
              FROM (SELECT *, ROW_NUMBER() OVER (ORDER BY POSITION) AS RANG
                      FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE
                     WHERE NOT TECHNIQUE) c
              JOIN ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER f
                ON IFF(:v_avec_entete, f.NOM_NORMALISE = c.NOM_NORMALISE, f.POS_FICHIER = c.RANG)
             WHERE f.POS_FICHIER <= :v_nb_col_fichier;

        -- Colonnes de la table absentes du fichier
        INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, COLONNE, MESSAGE)
        SELECT IFF(c.OBLIGATOIRE, 'ERREUR', 'INFO'),
               IFF(c.OBLIGATOIRE, 'COLONNE_MANQUANTE', 'COLONNE_OPTIONNELLE_ABSENTE'),
               c.NOM_COLONNE,
               IFF(c.OBLIGATOIRE,
                   IFF(:v_avec_entete, 'Colonne de la table absente de l''en-tete du fichier',
                       'Le fichier a moins de champs que la table n''a de colonnes'),
                   'Colonne avec valeur par defaut ou identite, absente du fichier : non alimentee')
          FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE c
         WHERE NOT c.TECHNIQUE
           AND NOT EXISTS (SELECT 1 FROM ED_UPLOADS.TMP_CHGT_MAPPING m WHERE m.NOM_COLONNE = c.NOM_COLONNE);

        -- Colonnes du fichier absentes de la table
        INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, COLONNE, MESSAGE)
        SELECT 'AVERTISSEMENT', 'COLONNE_EN_PLUS',
               COALESCE(f.NOM_BRUT, 'position ' || f.POS_FICHIER),
               'Colonne du fichier absente de la table : ignoree au chargement'
          FROM ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER f
         WHERE f.NOM_NORMALISE IS NOT NULL
           AND f.POS_FICHIER <= :v_nb_col_min
           AND NOT EXISTS (SELECT 1 FROM ED_UPLOADS.TMP_CHGT_MAPPING m WHERE m.POS_FICHIER = f.POS_FICHIER);

        -- Ordre des colonnes communes différent de celui de la table (structure changée)
        IF (v_avec_entete) THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, COLONNE, NB_LIGNES, NUMERO_LIGNE, MESSAGE)
            SELECT 'ERREUR', 'ORDRE_COLONNES_CHANGE',
                   LISTAGG(NOM_COLONNE, ', ') WITHIN GROUP (ORDER BY POS_FICHIER), NULL, :v_nb_ignore,
                   'Colonnes dans un autre ordre que la table (ordre du fichier indique dans COLONNE)'
              FROM (SELECT NOM_COLONNE, POS_FICHIER,
                           RANK() OVER (ORDER BY POS_FICHIER)    AS RANG_FICHIER,
                           RANK() OVER (ORDER BY POSITION_CIBLE) AS RANG_TABLE
                      FROM ED_UPLOADS.TMP_CHGT_MAPPING)
             WHERE RANG_FICHIER <> RANG_TABLE
            HAVING COUNT(*) > 0;
        END IF;

        SELECT COUNT(*) INTO :v_n FROM ED_UPLOADS.TMP_CHGT_MAPPING;
        IF (v_n = 0) THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, MESSAGE)
            VALUES ('ERREUR', 'AUCUNE_COLONNE_COMMUNE', 'Aucune colonne du fichier ne correspond a la table');
        END IF;

        SELECT COUNT_IF(NIVEAU = 'ERREUR') INTO :v_n FROM ED_UPLOADS.TMP_CHGT_ANOMALIES;
        IF (v_n > 0) THEN
            RAISE e_bloquant;
        END IF;

        -- -------------------------------------------------------------
        -- 7. Contrôles de données, en un seul passage sur le fichier :
        --    valeur non convertible dans le type de la colonne (type changé), longueur dépassée,
        --    NULL dans une colonne NOT NULL.
        -- -------------------------------------------------------------
        UPDATE ED_UPLOADS.TMP_CHGT_MAPPING
           SET EXPR_SRC = REPLACE(:v_tpl_src, '{v}', 'b.C' || POS_FICHIER);

        UPDATE ED_UPLOADS.TMP_CHGT_MAPPING
           SET EXPR_CONV = CASE TYPE_BASE
               WHEN 'TEXT'          THEN EXPR_SRC
               WHEN 'NUMBER'        THEN 'TRY_TO_NUMBER(' || REPLACE(:v_tpl_num, '{v}', EXPR_SRC) || ', '
                                         || COALESCE(NUM_PRECISION, 38) || ', ' || COALESCE(NUM_SCALE, 0) || ')'
               WHEN 'FLOAT'         THEN 'TRY_TO_DOUBLE(' || REPLACE(:v_tpl_num, '{v}', EXPR_SRC) || ')'
               WHEN 'DATE'          THEN REPLACE(:v_tpl_date, '{v}', EXPR_SRC)
               WHEN 'TIMESTAMP_NTZ' THEN REPLACE(REPLACE(:v_tpl_ts, '{v}', EXPR_SRC), '{f}', 'TRY_TO_TIMESTAMP_NTZ')
               WHEN 'TIMESTAMP_LTZ' THEN REPLACE(REPLACE(:v_tpl_ts, '{v}', EXPR_SRC), '{f}', 'TRY_TO_TIMESTAMP_LTZ')
               WHEN 'TIMESTAMP_TZ'  THEN REPLACE(REPLACE(:v_tpl_ts, '{v}', EXPR_SRC), '{f}', 'TRY_TO_TIMESTAMP_TZ')
               WHEN 'TIME'          THEN 'TRY_TO_TIME(' || EXPR_SRC || ')'
               WHEN 'BOOLEAN'       THEN 'TRY_TO_BOOLEAN(' || EXPR_SRC || ')'
               WHEN 'VARIANT'       THEN 'TRY_PARSE_JSON(' || EXPR_SRC || ')'
               WHEN 'OBJECT'        THEN 'IFF(IS_OBJECT(TRY_PARSE_JSON(' || EXPR_SRC || ')), TRY_PARSE_JSON(' || EXPR_SRC || ')::OBJECT, NULL)'
               WHEN 'ARRAY'         THEN 'IFF(IS_ARRAY(TRY_PARSE_JSON(' || EXPR_SRC || ')), TRY_PARSE_JSON(' || EXPR_SRC || ')::ARRAY, NULL)'
               WHEN 'BINARY'        THEN 'TRY_TO_BINARY(' || EXPR_SRC || ', ''HEX'')'
               ELSE 'TRY_CAST(' || EXPR_SRC || ' AS ' || TYPE_SQL || ')'
           END;

        SELECT LISTAGG(CONTROLE, ', ')
          INTO :v_union
          FROM (
                SELECT 'OBJECT_CONSTRUCT(''code'', ''TYPE_INCOMPATIBLE'', ''col'', ' || ED_UPLOADS.FN_CHGT_LITTERAL(NOM_COLONNE)
                    || ', ''msg'', ' || ED_UPLOADS.FN_CHGT_LITTERAL('Valeurs non convertibles en ' || TYPE_SQL || ' (type de la colonne)')
                    || ', ''nb'', COUNT_IF((' || EXPR_SRC || ') IS NOT NULL AND (' || EXPR_CONV || ') IS NULL)'
                    || ', ''ligne'', MIN(IFF((' || EXPR_SRC || ') IS NOT NULL AND (' || EXPR_CONV || ') IS NULL, b.NUM_LIGNE, NULL))'
                    || ', ''ex'', LEFT(MIN(IFF((' || EXPR_SRC || ') IS NOT NULL AND (' || EXPR_CONV || ') IS NULL, ' || EXPR_SRC || ', NULL)), 200))' AS CONTROLE
                  FROM ED_UPLOADS.TMP_CHGT_MAPPING
                 WHERE TYPE_BASE <> 'TEXT'
                UNION ALL
                SELECT 'OBJECT_CONSTRUCT(''code'', ''DECIMALES_EN_TROP'', ''col'', ' || ED_UPLOADS.FN_CHGT_LITTERAL(NOM_COLONNE)
                    || ', ''msg'', ' || ED_UPLOADS.FN_CHGT_LITTERAL('Valeurs avec plus de ' || COALESCE(NUM_SCALE, 0)
                                                                              || ' decimale(s) : elles seraient arrondies (' || TYPE_SQL || ')')
                    || ', ''nb'', COUNT_IF(LENGTH(REGEXP_SUBSTR(' || REPLACE(:v_tpl_num, '{v}', EXPR_SRC)
                    || ', ''[.]([0-9]*[1-9])0*$'', 1, 1, ''e'', 1)) > ' || COALESCE(NUM_SCALE, 0) || ')'
                    || ', ''ligne'', MIN(IFF(LENGTH(REGEXP_SUBSTR(' || REPLACE(:v_tpl_num, '{v}', EXPR_SRC)
                    || ', ''[.]([0-9]*[1-9])0*$'', 1, 1, ''e'', 1)) > ' || COALESCE(NUM_SCALE, 0) || ', b.NUM_LIGNE, NULL))'
                    || ', ''ex'', LEFT(MIN(IFF(LENGTH(REGEXP_SUBSTR(' || REPLACE(:v_tpl_num, '{v}', EXPR_SRC)
                    || ', ''[.]([0-9]*[1-9])0*$'', 1, 1, ''e'', 1)) > ' || COALESCE(NUM_SCALE, 0) || ', ' || EXPR_SRC || ', NULL)), 200))'
                  FROM ED_UPLOADS.TMP_CHGT_MAPPING
                 WHERE TYPE_BASE = 'NUMBER'
                UNION ALL
                SELECT 'OBJECT_CONSTRUCT(''code'', ''LONGUEUR_DEPASSEE'', ''col'', ' || ED_UPLOADS.FN_CHGT_LITTERAL(NOM_COLONNE)
                    || ', ''msg'', ' || ED_UPLOADS.FN_CHGT_LITTERAL('Valeurs plus longues que ' || LONGUEUR_MAX || ' caracteres')
                    || ', ''nb'', COUNT_IF(LENGTH(' || EXPR_SRC || ') > ' || LONGUEUR_MAX || ')'
                    || ', ''ligne'', MIN(IFF(LENGTH(' || EXPR_SRC || ') > ' || LONGUEUR_MAX || ', b.NUM_LIGNE, NULL))'
                    || ', ''ex'', LEFT(MIN(IFF(LENGTH(' || EXPR_SRC || ') > ' || LONGUEUR_MAX || ', ' || EXPR_SRC || ', NULL)), 200))'
                  FROM ED_UPLOADS.TMP_CHGT_MAPPING
                 WHERE TYPE_BASE = 'TEXT' AND LONGUEUR_MAX IS NOT NULL AND LONGUEUR_MAX < 16777216
                UNION ALL
                SELECT 'OBJECT_CONSTRUCT(''code'', ''VALEUR_NULLE_INTERDITE'', ''col'', ' || ED_UPLOADS.FN_CHGT_LITTERAL(NOM_COLONNE)
                    || ', ''msg'', ''Valeur vide dans une colonne NOT NULL'''
                    || ', ''nb'', COUNT_IF((' || EXPR_SRC || ') IS NULL)'
                    || ', ''ligne'', MIN(IFF((' || EXPR_SRC || ') IS NULL, b.NUM_LIGNE, NULL)))'
                  FROM ED_UPLOADS.TMP_CHGT_MAPPING
                 WHERE NOT NULLABLE
               );

        v_union := NULLIF(v_union, '');   -- LISTAGG sans ligne renvoie '' et non NULL
        IF (v_union IS NOT NULL AND v_nb_donnees > 0) THEN
            v_sql := 'INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES '
                  || '(NIVEAU, CODE_ANOMALIE, COLONNE, NB_LIGNES, NUMERO_LIGNE, EXEMPLE_VALEUR, MESSAGE) '
                  || 'SELECT ''AVERTISSEMENT'', a.VALUE:code::VARCHAR, a.VALUE:col::VARCHAR, a.VALUE:nb::NUMBER, '
                  || 'a.VALUE:ligne::NUMBER, a.VALUE:ex::VARCHAR, ''Lignes ecartees : '' || a.VALUE:msg::VARCHAR '
                  || 'FROM (SELECT ARRAY_CONSTRUCT(' || v_union || ') AS CONTROLES '
                  || 'FROM ED_UPLOADS.TMP_CHGT_BRUT b WHERE ' || v_filtre || ') s, '
                  || 'LATERAL FLATTEN(INPUT => s.CONTROLES) a WHERE a.VALUE:nb::NUMBER > 0';
            EXECUTE IMMEDIATE :v_sql;
        END IF;

        -- Lignes en défaut écartées : le reste du fichier est chargé (avertissements ci-dessus)
        SELECT LISTAGG(COND, ' OR ')
          INTO :v_cond
          FROM (
                SELECT '((' || EXPR_SRC || ') IS NOT NULL AND (' || EXPR_CONV || ') IS NULL)' AS COND
                  FROM ED_UPLOADS.TMP_CHGT_MAPPING
                 WHERE TYPE_BASE <> 'TEXT'
                UNION ALL
                SELECT '(LENGTH(REGEXP_SUBSTR(' || REPLACE(:v_tpl_num, '{v}', EXPR_SRC)
                    || ', ''[.]([0-9]*[1-9])0*$'', 1, 1, ''e'', 1)) > ' || COALESCE(NUM_SCALE, 0) || ')'
                  FROM ED_UPLOADS.TMP_CHGT_MAPPING
                 WHERE TYPE_BASE = 'NUMBER'
                UNION ALL
                SELECT '(LENGTH(' || EXPR_SRC || ') > ' || LONGUEUR_MAX || ')'
                  FROM ED_UPLOADS.TMP_CHGT_MAPPING
                 WHERE TYPE_BASE = 'TEXT' AND LONGUEUR_MAX IS NOT NULL AND LONGUEUR_MAX < 16777216
                UNION ALL
                SELECT '((' || EXPR_SRC || ') IS NULL)'
                  FROM ED_UPLOADS.TMP_CHGT_MAPPING
                 WHERE NOT NULLABLE
               );
        v_cond := NULLIF(v_cond, '');   -- LISTAGG sans ligne renvoie '' et non NULL
        IF (v_cond IS NOT NULL AND v_nb_donnees > 0) THEN
            v_sql := 'UPDATE ED_UPLOADS.TMP_CHGT_BRUT SET EST_REJETEE = TRUE WHERE NUM_LIGNE IN ('
                  || 'SELECT b.NUM_LIGNE FROM ED_UPLOADS.TMP_CHGT_BRUT b WHERE ' || v_filtre || ' AND (' || v_cond || '))';
            EXECUTE IMMEDIATE :v_sql;
            SELECT COUNT_IF(EST_REJETEE) INTO :v_n FROM ED_UPLOADS.TMP_CHGT_BRUT;
            v_nb_invalides := COALESCE(v_n, 0) - v_nb_mal_formees;
        END IF;

        -- Aucune ligne valide, ou part de lignes écartées au-delà du seuil (% des lignes de données lues,
        -- illisibles comprises, hors en-tête et lignes vides) : fichier refusé
        v_nb_ecartees := COALESCE(v_lignes_rejetees, 0) + v_nb_mal_formees + v_nb_invalides;
        IF (v_nb_donnees > 0 AND v_nb_donnees - v_nb_mal_formees - v_nb_invalides <= 0) THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, NB_LIGNES, MESSAGE)
            SELECT 'ERREUR', 'TOUTES_LIGNES_ECARTEES', :v_nb_ecartees,
                   'Aucune ligne valide : toutes les lignes sont ecartees, fichier refuse pour ne pas vider la table';
        ELSEIF (v_nb_ecartees * 100 > v_seuil_rejet * (v_nb_donnees + COALESCE(v_lignes_rejetees, 0))) THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, NB_LIGNES, MESSAGE)
            SELECT 'ERREUR', 'TROP_DE_LIGNES_ECARTEES', :v_nb_ecartees,
                   :v_nb_ecartees || ' ligne(s) ecartee(s) sur ' || (:v_nb_donnees + COALESCE(:v_lignes_rejetees, 0))
                   || ' (' || ROUND(:v_nb_ecartees * 100 / (:v_nb_donnees + COALESCE(:v_lignes_rejetees, 0)), 2)
                   || ' %), au-dela du seuil tolere de ' || :v_seuil_rejet::FLOAT
                   || ' % (options.seuil_lignes_rejetees) : fichier refuse';
        END IF;

        SELECT COUNT_IF(NIVEAU = 'ERREUR') INTO :v_n FROM ED_UPLOADS.TMP_CHGT_ANOMALIES;
        IF (v_n > 0) THEN
            RAISE e_bloquant;
        END IF;

        -- -------------------------------------------------------------
        -- 8. Insertion des lignes converties dans la table temporaire typée
        -- -------------------------------------------------------------
        SELECT LISTAGG('"' || REPLACE(NOM_COLONNE, '"', '""') || '"', ', ') WITHIN GROUP (ORDER BY POSITION_CIBLE),
               LISTAGG(EXPR_CONV, ', ') WITHIN GROUP (ORDER BY POSITION_CIBLE)
          INTO :v_ins_cols, :v_ins_vals
          FROM ED_UPLOADS.TMP_CHGT_MAPPING;

        SELECT LISTAGG('"' || REPLACE(NOM_COLONNE, '"', '""') || '"', ', ') WITHIN GROUP (ORDER BY POSITION),
               LISTAGG(CASE NOM_NORMALISE
                           WHEN 'NOM_FICHIER'       THEN ED_UPLOADS.FN_CHGT_LITTERAL(:v_nom_court)
                           WHEN 'NUM_LIGNE_FICHIER' THEN 'b.NUM_LIGNE'
                           WHEN 'ID_EXECUTION'      THEN ED_UPLOADS.FN_CHGT_LITTERAL(:P_ID_EXECUTION)
                           ELSE 'ED_UPLOADS.FN_CHGT_MAINTENANT()'
                       END, ', ') WITHIN GROUP (ORDER BY POSITION)
          INTO :v_tech_cols, :v_tech_vals
          FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE
         WHERE TECHNIQUE;

        v_tech_cols := NULLIF(v_tech_cols, '');   -- table sans colonne technique : LISTAGG renvoie ''
        v_tech_vals := NULLIF(v_tech_vals, '');
        v_sql := 'INSERT INTO ED_UPLOADS.TMP_CHGT_CIBLE (' || v_ins_cols
              || IFF(v_tech_cols IS NULL, '', ', ' || v_tech_cols) || ') '
              || 'SELECT ' || v_ins_vals || IFF(v_tech_vals IS NULL, '', ', ' || v_tech_vals)
              || ' FROM ED_UPLOADS.TMP_CHGT_BRUT b WHERE ' || v_filtre;
        EXECUTE IMMEDIATE :v_sql;
        SELECT $1 INTO :v_nb_temp FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

        UPDATE ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE
           SET ALIMENTEE = TRUE
         WHERE TECHNIQUE
            OR NOM_COLONNE IN (SELECT NOM_COLONNE FROM ED_UPLOADS.TMP_CHGT_MAPPING);

        IF (v_nb_temp <> v_nb_donnees - v_nb_mal_formees - v_nb_invalides) THEN
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, NB_LIGNES, MESSAGE)
            SELECT 'ERREUR', 'ECART_LIGNES', ABS(:v_nb_donnees - :v_nb_mal_formees - :v_nb_invalides - :v_nb_temp),
                   'Lignes inserees en table temporaire (' || :v_nb_temp || ') differentes des lignes de donnees retenues ('
                   || (:v_nb_donnees - :v_nb_mal_formees - :v_nb_invalides) || ' = ' || :v_nb_donnees || ' lues - '
                   || (:v_nb_mal_formees + :v_nb_invalides) || ' ecartees)';
        END IF;

    EXCEPTION
        WHEN e_bloquant THEN
            NULL;   -- anomalies déjà enregistrées dans TMP_CHGT_ANOMALIES
        WHEN OTHER THEN
            v_err := SQLERRM;
            INSERT INTO ED_UPLOADS.TMP_CHGT_ANOMALIES (NIVEAU, CODE_ANOMALIE, MESSAGE)
            SELECT 'ERREUR', 'ERREUR_TECHNIQUE', 'Erreur inattendue pendant la preparation du fichier : ' || :v_err;
    END;

    -- -----------------------------------------------------------------
    -- 9. Journalisation du fichier
    -- -----------------------------------------------------------------
    INSERT INTO ED_UPLOADS.LOG_CHARGEMENT_ERREUR
        (ID_EXECUTION, ID_REGLE, STAGE, NOM_FICHIER, TABLE_CIBLE, NIVEAU, CODE_ANOMALIE, COLONNE,
         NB_LIGNES, NUMERO_LIGNE, EXEMPLE_VALEUR, MESSAGE, DT_ANOMALIE)
    SELECT :P_ID_EXECUTION, :P_ID_REGLE, :P_STAGE, :P_FICHIER, :P_TABLE_CIBLE, NIVEAU, CODE_ANOMALIE, LEFT(COLONNE, 2000),
           NB_LIGNES, NUMERO_LIGNE, LEFT(EXEMPLE_VALEUR, 1000), MESSAGE,
           ED_UPLOADS.FN_CHGT_MAINTENANT()
      FROM ED_UPLOADS.TMP_CHGT_ANOMALIES
     WHERE NIVEAU <> 'INFO';   -- le log ne garde que les vraies anomalies (ERREUR, AVERTISSEMENT)

    -- Comptage seul : avec LISTAGG(DISTINCT ...) dans la même requête, une table d'anomalies vide
    -- (fichier parfait sur une table existante) rendait NULL au lieu de 0 et le fichier passait en ERREUR
    -- sans message. COALESCE par sécurité.
    SELECT COUNT_IF(NIVEAU = 'ERREUR'), COUNT_IF(NIVEAU = 'AVERTISSEMENT')
      INTO :v_nb_erreurs, :v_nb_avert
      FROM ED_UPLOADS.TMP_CHGT_ANOMALIES;
    v_nb_erreurs := COALESCE(v_nb_erreurs, 0);
    v_nb_avert   := COALESCE(v_nb_avert, 0);

    v_statut := IFF(v_nb_erreurs = 0, 'VALIDE', 'ERREUR');
    IF (v_nb_erreurs > 0) THEN
        SELECT LISTAGG(DISTINCT CODE_ANOMALIE, ', ')
          INTO :v_message
          FROM ED_UPLOADS.TMP_CHGT_ANOMALIES
         WHERE NIVEAU = 'ERREUR';
        v_message := 'Erreurs : ' || COALESCE(NULLIF(v_message, ''), 'voir le detail') || '. Detail dans LOG_CHARGEMENT_ERREUR';
        v_nb_temp := 0;
    ELSE
        v_message := NULL;
    END IF;

    -- Avertissements : nombre de lignes écartées et raison, lisibles directement dans LOG_CHARGEMENT_FICHIER
    IF (v_nb_avert > 0) THEN
        SELECT LISTAGG(CODE_ANOMALIE || IFF(COLONNE IS NULL, '', ' [' || LEFT(COLONNE, 100) || ']')
                       || IFF(NB_LIGNES IS NULL, '', ' : ' || NB_LIGNES || ' ligne(s)')
                       || IFF(NUMERO_LIGNE IS NULL, '', ', 1re ligne ' || NUMERO_LIGNE), ' ; ')
                   WITHIN GROUP (ORDER BY CODE_ANOMALIE, COLONNE)
          INTO :v_message_avert
          FROM ED_UPLOADS.TMP_CHGT_ANOMALIES
         WHERE NIVEAU = 'AVERTISSEMENT';
        v_message := LEFT(COALESCE(v_message || '. ', '')
                     || IFF(v_nb_ecartees > 0, v_nb_ecartees || ' ligne(s) ecartee(s). ', '')
                     || 'Avertissements : ' || COALESCE(NULLIF(v_message_avert, ''), 'voir LOG_CHARGEMENT_ERREUR'), 10000);
    END IF;

    UPDATE ED_UPLOADS.LOG_CHARGEMENT_FICHIER
       SET STATUT                     = :v_statut,
           FICHIER_CONVERTI           = :v_fichier_converti,
           NB_COLONNES_FICHIER        = :v_nb_col_fichier,
           NB_COLONNES_TABLE          = :v_nb_col_table,
           NB_LIGNES_FICHIER          = :v_nb_lignes_fichier,
           NB_LIGNES_REJETEES         = :v_lignes_rejetees,
           NB_LIGNES_VIDES            = :v_nb_lignes_vides,
           NB_LIGNES_TABLE_TEMPORAIRE = :v_nb_temp,
           NB_ERREURS                 = :v_nb_erreurs,
           NB_AVERTISSEMENTS          = :v_nb_avert,
           MESSAGE                    = :v_message,
           QUERY_ID_COPY              = :v_qid_copy,
           DT_FIN                     = ED_UPLOADS.FN_CHGT_MAINTENANT()
     WHERE ID_EXECUTION = :P_ID_EXECUTION
       AND STAGE        = :P_STAGE
       AND NOM_FICHIER  = :P_FICHIER
       AND TABLE_CIBLE  = :P_TABLE_CIBLE;

    DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_BRUT;
    DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_COLONNES_FICHIER;
    DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_MAPPING;
    DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_INFERENCE;
    DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_ANOMALIES;

    RETURN OBJECT_CONSTRUCT(
        'statut', v_statut,
        'nb_lignes_fichier', v_nb_lignes_fichier,
        'nb_lignes_table_temporaire', v_nb_temp,
        'nb_erreurs', v_nb_erreurs,
        'nb_avertissements', v_nb_avert);
END;
$$;

-- >>>>>>>>>>>>>>>>>>>> 04_procedure_sp_charger_fichiers.sql >>>>>>>>>>>>>>>>>>>>
-- =====================================================================
-- 04 - SP_CHARGER_FICHIERS : point d'entrée (appelé par Airflow)
--
-- Reçoit la liste des fichiers déposés, trouve la règle de chaque fichier
-- (META_CHARGEMENT_FICHIER), puis traite les tables cibles une par une :
--
--   1. structure de la table finale lue dans INFORMATION_SCHEMA (table absente : créée plus loin)
--   2. chaque fichier est lu, contrôlé et chargé en table TEMPORAIRE typée
--      (SP_CHGT_PREPARER_FICHIER) ; la table finale n'est pas touchée
--   3. si un fichier de la table est en erreur : aucun fichier de cette table n'est chargé
--      (les autres passent ANNULE), la table finale reste intacte
--   4. sinon : création de la table si absente, puis dans une transaction
--      INSERT OVERWRITE (mode OVERWRITE) ou INSERT (mode APPEND) depuis la table temporaire,
--      contrôle du nombre de lignes écrites, COMMIT (ou ROLLBACK)
--   5. la table temporaire est supprimée, les logs sont complétés
--
-- Pas de TRUNCATE, pas de SWAP : si l'insertion échoue, la transaction est annulée
-- et la table finale garde exactement son contenu précédent.
--
-- Paramètres :
--   P_FICHIERS     liste des fichiers : '@BD.SCHEMA.STAGE/chemin/fichier.csv' (recommandé),
--                  {"stage": "BD.SCHEMA.STAGE", "fichier": "chemin/fichier.csv"}, ou 'chemin/fichier.csv' + P_STAGE
--   P_STAGE        stage par défaut des chemins relatifs (facultatif)
--   P_DRY_RUN      TRUE = simulation : tous les contrôles, aucune écriture en table finale, aucune création
--   P_ERREUR_SI_KO TRUE = lève une exception si un fichier est en erreur (la tâche Airflow échoue)
--   P_FORCER       TRUE = recharge en mode APPEND un fichier déjà chargé
--
-- Retour : VARIANT {id_execution, statut, nb_fichiers_recus, nb_fichiers_charges, ..., nb_lignes_chargees}
-- Suivi  : V_CHARGEMENT_EXECUTION (vue), LOG_CHARGEMENT_FICHIER, LOG_CHARGEMENT_ERREUR (même ID_EXECUTION)
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA ED_UPLOADS;

-- ---------------------------------------------------------------------
-- SP_CHGT_NETTOYER_CONVERSIONS : supprime les CSV temporaires issus des XLSX d'une exécution
-- (sous-dossier _conversion_chgt/<id_execution>/ de chaque stage source). Lit la table de session
-- TMP_CHGT_FICHIERS de l'appelant. Ne lève jamais d'erreur : un échec de nettoyage ne doit pas
-- faire échouer le chargement.
-- ---------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE SP_CHGT_NETTOYER_CONVERSIONS(P_ID_EXECUTION VARCHAR)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    v_stage       VARCHAR;
    v_sql         VARCHAR;
    rs_conversion RESULTSET;
BEGIN
    rs_conversion := (SELECT DISTINCT STAGE
                        FROM ED_UPLOADS.TMP_CHGT_FICHIERS
                       WHERE STAGE IS NOT NULL
                         AND (NOM_FICHIER ILIKE '%.xlsx' OR NOM_FICHIER ILIKE '%.xlsm'));
    FOR c IN rs_conversion DO
        v_stage := c.STAGE;
        BEGIN
            v_sql := 'REMOVE @' || v_stage || '/_conversion_chgt/' || P_ID_EXECUTION || '/';
            EXECUTE IMMEDIATE :v_sql;
        EXCEPTION
            WHEN OTHER THEN
                NULL;
        END;
    END FOR;
    RETURN 'OK';
EXCEPTION
    WHEN OTHER THEN
        RETURN 'Nettoyage incomplet : ' || SQLERRM;
END;
$$;

-- Ancienne version (4 paramètres) : supprimée pour éviter deux procédures de même nom
DROP PROCEDURE IF EXISTS ED_UPLOADS.SP_CHARGER_FICHIERS(ARRAY, VARCHAR, BOOLEAN, BOOLEAN);

CREATE OR REPLACE PROCEDURE SP_CHARGER_FICHIERS(
    P_FICHIERS     ARRAY,
    P_STAGE        VARCHAR DEFAULT NULL,
    P_DRY_RUN      BOOLEAN DEFAULT FALSE,
    P_ERREUR_SI_KO BOOLEAN DEFAULT TRUE,
    P_FORCER       BOOLEAN DEFAULT FALSE
)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    e_ko    EXCEPTION (-20001, 'SP_CHARGER_FICHIERS : au moins un fichier en erreur. Voir V_CHARGEMENT_EXECUTION, LOG_CHARGEMENT_FICHIER et LOG_CHARGEMENT_ERREUR (derniere execution).');
    e_param EXCEPTION (-20002, 'SP_CHARGER_FICHIERS : liste de fichiers absente (P_FICHIERS NULL).');

    v_run            VARCHAR DEFAULT UUID_STRING();
    v_dry            BOOLEAN;
    v_forcer         BOOLEAN;
    v_stage_defaut   VARCHAR;
    v_maintenant     TIMESTAMP_NTZ;
    v_t0             TIMESTAMP_NTZ;

    -- Table en cours
    v_base           VARCHAR;
    v_schema         VARCHAR;
    v_table          VARCHAR;
    v_table_complete VARCHAR;
    v_mode           VARCHAR;
    v_nb_modes       INTEGER;
    v_table_existe   BOOLEAN;
    v_table_creee    BOOLEAN;
    v_code_table     VARCHAR;
    v_msg_table      VARCHAR;
    v_etape          VARCHAR;
    v_def            VARCHAR;
    v_cols           VARCHAR;
    v_sql            VARCHAR;
    v_qid            VARCHAR;
    v_err            VARCHAR;
    v_n              INTEGER;
    v_nb_err_tbl     INTEGER;
    v_nb_valides     INTEGER;
    v_nb_temp        INTEGER;
    v_nb_inseres     INTEGER;
    v_nb_finale      INTEGER;

    -- Fichier en cours
    v_stage_f        VARCHAR;
    v_fichier_f      VARCHAR;
    v_regle_f        NUMBER;

    -- Bilan
    v_nb_recus       INTEGER DEFAULT 0;
    v_nb_charges     INTEGER DEFAULT 0;
    v_nb_deja        INTEGER DEFAULT 0;
    v_nb_erreur      INTEGER DEFAULT 0;
    v_nb_annules     INTEGER DEFAULT 0;
    v_nb_nr          INTEGER DEFAULT 0;
    v_nb_amb         INTEGER DEFAULT 0;
    v_nb_avert       INTEGER DEFAULT 0;
    v_nb_lignes      INTEGER DEFAULT 0;
    v_statut         VARCHAR;
    v_resultat       VARIANT;

    rs_tables        RESULTSET;
    rs_fichiers      RESULTSET;
BEGIN
    IF (P_FICHIERS IS NULL) THEN
        RAISE e_param;
    END IF;
    v_dry          := COALESCE(P_DRY_RUN, FALSE);
    v_forcer       := COALESCE(P_FORCER, FALSE);
    v_stage_defaut := UPPER(LTRIM(TRIM(COALESCE(P_STAGE, '')), '@'));
    v_t0           := ED_UPLOADS.FN_CHGT_MAINTENANT();

    -- (plus de LOG_CHARGEMENT_EXECUTION : la synthèse par appel est la vue V_CHARGEMENT_EXECUTION)

    BEGIN
        -- -------------------------------------------------------------
        -- 1. Liste reçue -> (stage, fichier), dédoublonnée
        --    Stage absent ou invalide => STAGE NULL => fichier NON_RECONNU
        -- -------------------------------------------------------------
        CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_FICHIERS AS
            WITH L AS (
                SELECT TRIM(f.VALUE::VARCHAR) AS CHEMIN, IS_OBJECT(f.VALUE) AS EST_OBJET, f.VALUE AS V
                  FROM TABLE(FLATTEN(INPUT => :P_FICHIERS)) f
                 WHERE f.VALUE IS NOT NULL
            ),
            P AS (
                SELECT CASE WHEN EST_OBJET THEN UPPER(LTRIM(TRIM(V:stage::VARCHAR), '@'))
                            WHEN CHEMIN LIKE '@%' THEN UPPER(SPLIT_PART(LTRIM(CHEMIN, '@'), '/', 1))
                            ELSE NULLIF(:v_stage_defaut, '') END AS S,
                       LTRIM(CASE WHEN EST_OBJET THEN TRIM(COALESCE(V:fichier::VARCHAR, V:file::VARCHAR, V:path::VARCHAR))
                                  WHEN CHEMIN LIKE '@%' THEN SUBSTR(LTRIM(CHEMIN, '@'),
                                                                    LENGTH(SPLIT_PART(LTRIM(CHEMIN, '@'), '/', 1)) + 2)
                                  ELSE CHEMIN END, '/') AS NOM_FICHIER
                  FROM L
            )
            SELECT DISTINCT IFF(REGEXP_LIKE(S, '[A-Za-z0-9_.$"]+'), S, NULL) AS STAGE, NOM_FICHIER
              FROM P
             WHERE NOM_FICHIER IS NOT NULL AND NOM_FICHIER <> ''
               -- CSV temporaires issus des XLSX (sous-dossier _conversion_chgt/ du stage) : jamais chargés
               AND NOT STARTSWITH(NOM_FICHIER, '_conversion_chgt/');
        SELECT COUNT(*) INTO :v_nb_recus FROM ED_UPLOADS.TMP_CHGT_FICHIERS;

        -- -------------------------------------------------------------
        -- 2. Fichier -> règle : même stage et chemin conforme au PATTERN_FICHIER (regex, correspondance complète)
        -- -------------------------------------------------------------
        CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_CORRESPONDANCE AS
            SELECT x.*,
                   SPLIT_PART(x.TABLE_COMPLETE, '.', 1) AS BASE_CIBLE,
                   SPLIT_PART(x.TABLE_COMPLETE, '.', 2) AS SCHEMA_CIBLE,
                   SPLIT_PART(x.TABLE_COMPLETE, '.', 3) AS TABLE_CIBLE,
                   (x.NB_REGLES = 1 AND x.MODE_CHARGEMENT = 'APPEND' AND NOT :v_forcer
                    AND d.NOM_FICHIER IS NOT NULL) AS DEJA_CHARGE
              FROM (SELECT t.STAGE, t.NOM_FICHIER, r.ID_REGLE,
                           COUNT(r.ID_REGLE) OVER (PARTITION BY t.STAGE, t.NOM_FICHIER)     AS NB_REGLES,
                           LISTAGG(r.ID_REGLE, ', ') OVER (PARTITION BY t.STAGE, t.NOM_FICHIER) AS REGLES,
                           -- TABLE_CIBLE : TABLE, SCHEMA.TABLE ou BD.SCHEMA.TABLE -> nom complet BD.SCHEMA.TABLE
                           -- (base par défaut : base courante de la session ; schéma par défaut : ED_UPLOADS)
                           CASE ARRAY_SIZE(SPLIT(UPPER(TRIM(r.TABLE_CIBLE)), '.'))
                               WHEN 1 THEN CURRENT_DATABASE() || '.ED_UPLOADS.' || UPPER(TRIM(r.TABLE_CIBLE))
                               WHEN 2 THEN CURRENT_DATABASE() || '.' || UPPER(TRIM(r.TABLE_CIBLE))
                               ELSE UPPER(TRIM(r.TABLE_CIBLE))
                           END                                                             AS TABLE_COMPLETE,
                           UPPER(TRIM(COALESCE(r.MODE_CHARGEMENT, 'OVERWRITE')))           AS MODE_CHARGEMENT
                      FROM ED_UPLOADS.TMP_CHGT_FICHIERS t
                      LEFT JOIN ED_UPLOADS.META_CHARGEMENT_FICHIER r
                             ON COALESCE(r.ACTIF, TRUE)
                            AND UPPER(LTRIM(TRIM(r.NOM_STAGE), '@')) = t.STAGE
                            AND REGEXP_LIKE(t.NOM_FICHIER, r.PATTERN_FICHIER)) x
              LEFT JOIN (SELECT DISTINCT STAGE, NOM_FICHIER, TABLE_CIBLE
                           FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER
                          WHERE STATUT IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT')) d
                     ON d.STAGE = x.STAGE AND d.NOM_FICHIER = x.NOM_FICHIER
                    AND d.TABLE_CIBLE = x.TABLE_COMPLETE;

        v_maintenant := ED_UPLOADS.FN_CHGT_MAINTENANT();

        -- Fichiers sans règle ou avec plusieurs règles : refusés
        INSERT INTO ED_UPLOADS.LOG_CHARGEMENT_FICHIER
            (ID_EXECUTION, STAGE, NOM_FICHIER, MODE_SIMULATION, STATUT, NB_LIGNES_TABLE_FINALE, NB_ERREURS, NB_AVERTISSEMENTS,
             TABLE_CREEE, MESSAGE, DT_DEBUT, DT_FIN)
        SELECT DISTINCT :v_run, STAGE, NOM_FICHIER, :v_dry, IFF(NB_REGLES = 0, 'NON_RECONNU', 'AMBIGU'), 0, 1, 0, FALSE,
               IFF(NB_REGLES = 0,
                   IFF(STAGE IS NULL, 'Stage absent ou invalide dans la liste recue',
                       'Aucune regle active de META_CHARGEMENT_FICHIER pour ce stage et ce nom de fichier'),
                   'Plusieurs regles actives correspondent (ID_REGLE ' || REGLES || ') : rendre les PATTERN_FICHIER exclusifs'),
               :v_maintenant, :v_maintenant
          FROM ED_UPLOADS.TMP_CHGT_CORRESPONDANCE
         WHERE NB_REGLES <> 1;

        INSERT INTO ED_UPLOADS.LOG_CHARGEMENT_ERREUR
            (ID_EXECUTION, STAGE, NOM_FICHIER, NIVEAU, CODE_ANOMALIE, MESSAGE, DT_ANOMALIE)
        SELECT DISTINCT :v_run, STAGE, NOM_FICHIER, 'ERREUR', IFF(NB_REGLES = 0, 'FICHIER_NON_RECONNU', 'FICHIER_AMBIGU'),
               IFF(NB_REGLES = 0,
                   IFF(STAGE IS NULL, 'Stage absent ou invalide dans la liste recue',
                       'Aucune regle active de META_CHARGEMENT_FICHIER pour ce stage et ce nom de fichier'),
                   'Plusieurs regles actives correspondent (ID_REGLE ' || REGLES || ')'),
               :v_maintenant
          FROM ED_UPLOADS.TMP_CHGT_CORRESPONDANCE
         WHERE NB_REGLES <> 1;

        -- Mode APPEND : fichier déjà chargé avec succès => ignoré (évite les doublons), sauf P_FORCER
        INSERT INTO ED_UPLOADS.LOG_CHARGEMENT_FICHIER
            (ID_EXECUTION, ID_REGLE, STAGE, NOM_FICHIER, TABLE_CIBLE, MODE_CHARGEMENT, MODE_SIMULATION, STATUT,
             NB_LIGNES_TABLE_FINALE, NB_ERREURS, NB_AVERTISSEMENTS, TABLE_CREEE, MESSAGE, DT_DEBUT, DT_FIN)
        SELECT :v_run, ID_REGLE, STAGE, NOM_FICHIER, TABLE_COMPLETE, MODE_CHARGEMENT, :v_dry, 'DEJA_CHARGE', 0, 0, 0, FALSE,
               'Fichier deja charge dans cette table (mode APPEND) : ignore. Relancer avec P_FORCER = TRUE pour le recharger',
               :v_maintenant, :v_maintenant
          FROM ED_UPLOADS.TMP_CHGT_CORRESPONDANCE
         WHERE DEJA_CHARGE;

        -- -------------------------------------------------------------
        -- 3. Une table cible à la fois
        -- -------------------------------------------------------------
        rs_tables := (SELECT BASE_CIBLE, SCHEMA_CIBLE, TABLE_CIBLE, TABLE_COMPLETE,
                             COUNT(DISTINCT MODE_CHARGEMENT) AS NB_MODES,
                             MIN(MODE_CHARGEMENT)            AS MODE_CHARGEMENT
                        FROM ED_UPLOADS.TMP_CHGT_CORRESPONDANCE
                       WHERE NB_REGLES = 1 AND NOT DEJA_CHARGE
                       GROUP BY BASE_CIBLE, SCHEMA_CIBLE, TABLE_CIBLE, TABLE_COMPLETE
                       ORDER BY TABLE_COMPLETE);

        FOR t IN rs_tables DO
            v_base           := t.BASE_CIBLE;
            v_schema         := t.SCHEMA_CIBLE;
            v_table          := t.TABLE_CIBLE;
            v_table_complete := t.TABLE_COMPLETE;
            v_nb_modes       := t.NB_MODES;
            v_mode           := t.MODE_CHARGEMENT;
            v_table_creee    := FALSE;
            v_code_table     := NULL;
            v_msg_table      := NULL;
            v_etape          := 'ERREUR_TECHNIQUE';

            BEGIN
                -- Configuration de la règle
                IF (NOT REGEXP_LIKE(COALESCE(v_table_complete, ''), '[A-Z0-9_$]+[.][A-Z0-9_$]+[.][A-Z0-9_$]+')) THEN
                    v_code_table := 'CONFIG_INVALIDE';
                    v_msg_table  := 'TABLE_CIBLE doit etre TABLE, SCHEMA.TABLE ou BD.SCHEMA.TABLE (caracteres autorises : A-Z, 0-9, _, $)';
                ELSEIF (v_nb_modes > 1 OR v_mode NOT IN ('OVERWRITE', 'APPEND')) THEN
                    v_code_table := 'CONFIG_INVALIDE';
                    v_msg_table  := 'MODE_CHARGEMENT doit etre OVERWRITE ou APPEND, et identique pour toutes les regles de la table';
                END IF;

                IF (v_code_table IS NULL) THEN
                    -- Structure de la table finale
                    CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE (
                        POSITION NUMBER, NOM_COLONNE VARCHAR, NOM_NORMALISE VARCHAR, TYPE_BASE VARCHAR, TYPE_SQL VARCHAR,
                        LONGUEUR_MAX NUMBER, NUM_PRECISION NUMBER, NUM_SCALE NUMBER, NULLABLE BOOLEAN,
                        OBLIGATOIRE BOOLEAN, TECHNIQUE BOOLEAN, ALIMENTEE BOOLEAN);
                    DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_CIBLE;

                    v_sql := 'INSERT INTO ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE '
                          || 'SELECT POS, NOM, NORM, TYPE_BASE, TYPE_SQL, LONGUEUR, PREC, ECH, NULLABLE, '
                          || 'NOT TECH AND DEFAUT IS NULL AND COALESCE(IDENTITE, ''NO'') = ''NO'', TECH, FALSE '
                          || 'FROM (SELECT c.ORDINAL_POSITION AS POS, c.COLUMN_NAME AS NOM, '
                          || 'ED_UPLOADS.FN_CHGT_NORMALISER_NOM(c.COLUMN_NAME) AS NORM, c.DATA_TYPE AS TYPE_BASE, '
                          || 'ED_UPLOADS.FN_CHGT_TYPE_SQL(c.DATA_TYPE, c.CHARACTER_MAXIMUM_LENGTH, '
                          || 'c.NUMERIC_PRECISION, c.NUMERIC_SCALE, c.DATETIME_PRECISION) AS TYPE_SQL, '
                          || 'c.CHARACTER_MAXIMUM_LENGTH AS LONGUEUR, c.NUMERIC_PRECISION AS PREC, c.NUMERIC_SCALE AS ECH, '
                          || 'c.IS_NULLABLE = ''YES'' AS NULLABLE, c.COLUMN_DEFAULT AS DEFAUT, c.IS_IDENTITY AS IDENTITE, '
                          || 'ED_UPLOADS.FN_CHGT_NORMALISER_NOM(c.COLUMN_NAME) '
                          || 'IN (''NOM_FICHIER'', ''NUM_LIGNE_FICHIER'', ''ID_EXECUTION'', ''DT_INSERT'') AS TECH '
                          || 'FROM ' || v_base || '.INFORMATION_SCHEMA.COLUMNS c '
                          || 'JOIN ' || v_base || '.INFORMATION_SCHEMA.TABLES tb '
                          || 'ON tb.TABLE_SCHEMA = c.TABLE_SCHEMA AND tb.TABLE_NAME = c.TABLE_NAME AND tb.TABLE_TYPE = ''BASE TABLE'' '
                          || 'WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ?)';
                    EXECUTE IMMEDIATE :v_sql USING (v_schema, v_table);

                    SELECT COUNT(*) INTO :v_n FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE;
                    v_table_existe := (v_n > 0);

                    -- Table absente : créée au moment de l'écriture, avec la structure du premier fichier valide
                    IF (v_table_existe) THEN
                        -- Table temporaire typée comme la table finale (sans contraintes ni défauts)
                        SELECT LISTAGG('"' || REPLACE(NOM_COLONNE, '"', '""') || '" ' || TYPE_SQL, ', ')
                                   WITHIN GROUP (ORDER BY POSITION)
                          INTO :v_def
                          FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE;
                        v_sql := 'CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_CIBLE (' || v_def || ')';
                        EXECUTE IMMEDIATE :v_sql;
                    END IF;
                END IF;

                IF (v_code_table IS NULL) THEN
                    -- Préparation de chaque fichier en table temporaire
                    rs_fichiers := (SELECT STAGE, NOM_FICHIER, ID_REGLE
                                      FROM ED_UPLOADS.TMP_CHGT_CORRESPONDANCE
                                     WHERE NB_REGLES = 1 AND NOT DEJA_CHARGE AND TABLE_COMPLETE = :v_table_complete
                                     ORDER BY NOM_FICHIER);
                    FOR f IN rs_fichiers DO
                        v_stage_f   := f.STAGE;
                        v_fichier_f := f.NOM_FICHIER;
                        v_regle_f   := f.ID_REGLE;
                        BEGIN
                            CALL ED_UPLOADS.SP_CHGT_PREPARER_FICHIER(:v_run, :v_regle_f, :v_stage_f, :v_fichier_f, :v_table_complete);
                        EXCEPTION
                            WHEN OTHER THEN
                                v_err := SQLERRM;
                                v_maintenant := ED_UPLOADS.FN_CHGT_MAINTENANT();
                                INSERT INTO ED_UPLOADS.LOG_CHARGEMENT_ERREUR
                                    (ID_EXECUTION, ID_REGLE, STAGE, NOM_FICHIER, TABLE_CIBLE, NIVEAU, CODE_ANOMALIE, MESSAGE, DT_ANOMALIE)
                                SELECT :v_run, :v_regle_f, :v_stage_f, :v_fichier_f, :v_table_complete, 'ERREUR', 'ERREUR_TECHNIQUE',
                                       'Echec de SP_CHGT_PREPARER_FICHIER : ' || :v_err, :v_maintenant;
                                MERGE INTO ED_UPLOADS.LOG_CHARGEMENT_FICHIER l
                                USING (SELECT 1 AS UN) s
                                   ON l.ID_EXECUTION = :v_run AND l.STAGE = :v_stage_f AND l.NOM_FICHIER = :v_fichier_f
                                  AND l.TABLE_CIBLE = :v_table_complete
                                WHEN MATCHED THEN UPDATE SET
                                    STATUT = 'ERREUR', NB_ERREURS = COALESCE(l.NB_ERREURS, 0) + 1, NB_LIGNES_TABLE_TEMPORAIRE = 0,
                                    MESSAGE = 'Erreur technique : ' || :v_err, DT_FIN = :v_maintenant
                                WHEN NOT MATCHED THEN INSERT
                                    (ID_EXECUTION, ID_REGLE, STAGE, NOM_FICHIER, TABLE_CIBLE, MODE_CHARGEMENT, MODE_SIMULATION, STATUT,
                                     NB_LIGNES_TABLE_TEMPORAIRE, NB_ERREURS, NB_AVERTISSEMENTS, TABLE_CREEE, MESSAGE, DT_DEBUT, DT_FIN)
                                VALUES (:v_run, :v_regle_f, :v_stage_f, :v_fichier_f, :v_table_complete, :v_mode, :v_dry, 'ERREUR',
                                        0, 1, 0, FALSE, 'Erreur technique : ' || :v_err, :v_maintenant, :v_maintenant);
                        END;
                    END FOR;

                    -- Lignes écrites par SP_CHGT_PREPARER_FICHIER : mode simulation de l'appel
                    UPDATE ED_UPLOADS.LOG_CHARGEMENT_FICHIER
                       SET MODE_SIMULATION = :v_dry
                     WHERE ID_EXECUTION = :v_run AND TABLE_CIBLE = :v_table_complete AND MODE_SIMULATION IS NULL;

                    -- Bilan de la table
                    SELECT COUNT_IF(STATUT = 'ERREUR'), COUNT_IF(STATUT = 'VALIDE'),
                           COALESCE(SUM(IFF(STATUT = 'VALIDE', NB_LIGNES_TABLE_TEMPORAIRE, 0)), 0)
                      INTO :v_nb_err_tbl, :v_nb_valides, :v_nb_temp
                      FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER
                     WHERE ID_EXECUTION = :v_run AND TABLE_CIBLE = :v_table_complete;
                    v_maintenant := ED_UPLOADS.FN_CHGT_MAINTENANT();

                    IF (v_nb_err_tbl > 0) THEN
                        -- Tout ou rien par table : la table finale n'est pas touchée
                        UPDATE ED_UPLOADS.LOG_CHARGEMENT_FICHIER
                           SET STATUT = 'ANNULE', NB_LIGNES_TABLE_FINALE = 0, ECART_LIGNES = NB_LIGNES_FICHIER,
                               MESSAGE = 'Fichier valide mais non charge : ' || :v_nb_err_tbl
                                         || ' autre(s) fichier(s) de la meme table en erreur. Table finale inchangee',
                               DT_FIN = :v_maintenant
                         WHERE ID_EXECUTION = :v_run AND TABLE_CIBLE = :v_table_complete AND STATUT = 'VALIDE';
                        UPDATE ED_UPLOADS.LOG_CHARGEMENT_FICHIER
                           SET NB_LIGNES_TABLE_FINALE = 0, ECART_LIGNES = NB_LIGNES_FICHIER
                         WHERE ID_EXECUTION = :v_run AND TABLE_CIBLE = :v_table_complete AND STATUT = 'ERREUR';

                    ELSEIF (v_nb_valides > 0 AND v_dry) THEN
                        UPDATE ED_UPLOADS.LOG_CHARGEMENT_FICHIER
                           SET STATUT = 'A_CHARGER', NB_LIGNES_TABLE_FINALE = 0,
                               MESSAGE = 'Simulation : fichier valide, ' || NB_LIGNES_TABLE_TEMPORAIRE || ' ligne(s) seraient chargees'
                                         || IFF(:v_table_existe, '', ' (table creee au chargement reel)')
                                         || IFF(MESSAGE IS NOT NULL, '. ' || MESSAGE, ''),
                               DT_FIN = :v_maintenant
                         WHERE ID_EXECUTION = :v_run AND TABLE_CIBLE = :v_table_complete AND STATUT = 'VALIDE';

                    ELSEIF (v_nb_valides > 0) THEN
                        -- Création de la table finale si absente (structure définie par le premier fichier)
                        v_etape := 'CREATION_TABLE_ECHEC';
                        IF (NOT v_table_existe) THEN
                            SELECT LISTAGG('"' || REPLACE(NOM_COLONNE, '"', '""') || '" ' || TYPE_SQL, ', ')
                                       WITHIN GROUP (ORDER BY POSITION)
                              INTO :v_def
                              FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE;
                            v_sql := 'CREATE TABLE ' || v_table_complete || ' (' || v_def || ') '
                                  || 'COMMENT = ''Creee par SP_CHARGER_FICHIERS (execution ' || v_run || ')''';
                            EXECUTE IMMEDIATE :v_sql;
                            v_table_creee := TRUE;
                        END IF;

                        -- Écriture en table finale, dans une transaction
                        v_etape := 'INSERTION_ECHEC';
                        SELECT LISTAGG('"' || REPLACE(NOM_COLONNE, '"', '""') || '"', ', ') WITHIN GROUP (ORDER BY POSITION)
                          INTO :v_cols
                          FROM ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE
                         WHERE ALIMENTEE;

                        BEGIN TRANSACTION;
                        v_sql := 'INSERT ' || IFF(v_mode = 'OVERWRITE', 'OVERWRITE ', '') || 'INTO ' || v_table_complete
                              || ' (' || v_cols || ') SELECT ' || v_cols || ' FROM ED_UPLOADS.TMP_CHGT_CIBLE';
                        EXECUTE IMMEDIATE :v_sql;
                        v_qid := LAST_QUERY_ID();
                        SELECT $1 INTO :v_nb_inseres FROM TABLE(RESULT_SCAN(:v_qid));

                        v_nb_finale := v_nb_inseres;
                        IF (v_mode = 'OVERWRITE') THEN
                            v_sql := 'SELECT COUNT(*) FROM ' || v_table_complete;
                            EXECUTE IMMEDIATE :v_sql;
                            SELECT $1 INTO :v_nb_finale FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
                        END IF;

                        IF (v_nb_inseres <> v_nb_temp OR v_nb_finale <> v_nb_temp) THEN
                            ROLLBACK;
                            v_code_table := 'ECART_LIGNES';
                            v_msg_table  := 'Controle apres insertion KO : ' || v_nb_temp || ' ligne(s) en table temporaire, '
                                         || v_nb_inseres || ' inseree(s), ' || v_nb_finale
                                         || ' en table finale. Transaction annulee, table finale inchangee';
                            IF (v_table_creee) THEN
                                v_sql := 'DROP TABLE IF EXISTS ' || v_table_complete;
                                EXECUTE IMMEDIATE :v_sql;
                                v_table_creee := FALSE;
                            END IF;
                        ELSE
                            COMMIT;
                            v_etape := 'ERREUR_TECHNIQUE';
                            v_maintenant := ED_UPLOADS.FN_CHGT_MAINTENANT();
                            UPDATE ED_UPLOADS.LOG_CHARGEMENT_FICHIER
                               SET STATUT = IFF(NB_AVERTISSEMENTS > 0, 'CHARGE_AVEC_AVERTISSEMENT', 'CHARGE'),
                                   NB_LIGNES_TABLE_FINALE = NB_LIGNES_TABLE_TEMPORAIRE,
                                   ECART_LIGNES = NB_LIGNES_FICHIER - NB_LIGNES_TABLE_TEMPORAIRE,
                                   TABLE_CREEE = :v_table_creee,
                                   QUERY_ID_INSERTION = :v_qid,
                                   MESSAGE = NB_LIGNES_TABLE_TEMPORAIRE || ' ligne(s) chargee(s) sur ' || NB_LIGNES_FICHIER
                                             || ' presente(s) dans le fichier'
                                             || IFF(NB_LIGNES_FICHIER <> NB_LIGNES_TABLE_TEMPORAIRE,
                                                    ' (ecart : lignes vides ou ecartees, voir LOG_CHARGEMENT_ERREUR)', '')
                                             || IFF(:v_mode = 'OVERWRITE', '. Table remplacee (INSERT OVERWRITE)', '. Lignes ajoutees (INSERT)')
                                             || IFF(:v_table_creee, '. Table creee a partir du fichier', '')
                                             || IFF(MESSAGE IS NOT NULL, '. ' || MESSAGE, ''),   -- raison des lignes ecartees
                                   DT_FIN = :v_maintenant
                             WHERE ID_EXECUTION = :v_run AND TABLE_CIBLE = :v_table_complete AND STATUT = 'VALIDE';

                        END IF;
                    END IF;
                END IF;
            EXCEPTION
                WHEN OTHER THEN
                    v_err := SQLERRM;
                    ROLLBACK;
                    IF (v_table_creee) THEN
                        BEGIN
                            v_sql := 'DROP TABLE IF EXISTS ' || v_table_complete;
                            EXECUTE IMMEDIATE :v_sql;
                            v_table_creee := FALSE;
                        EXCEPTION
                            WHEN OTHER THEN
                                NULL;
                        END;
                    END IF;
                    v_code_table := v_etape;
                    v_msg_table  := CASE v_etape
                                        WHEN 'INSERTION_ECHEC' THEN 'Insertion en table finale en echec, transaction annulee (table finale inchangee) : '
                                        WHEN 'CREATION_TABLE_ECHEC' THEN 'Creation de la table finale en echec : '
                                        ELSE 'Erreur technique pendant le traitement de la table : '
                                    END || v_err;
            END;

            -- Erreur au niveau de la table : tous ses fichiers passent en ERREUR
            IF (v_code_table IS NOT NULL) THEN
                v_maintenant := ED_UPLOADS.FN_CHGT_MAINTENANT();
                INSERT INTO ED_UPLOADS.LOG_CHARGEMENT_ERREUR
                    (ID_EXECUTION, ID_REGLE, STAGE, NOM_FICHIER, TABLE_CIBLE, NIVEAU, CODE_ANOMALIE, MESSAGE, DT_ANOMALIE)
                SELECT :v_run, ID_REGLE, STAGE, NOM_FICHIER, :v_table_complete, 'ERREUR', :v_code_table, :v_msg_table, :v_maintenant
                  FROM ED_UPLOADS.TMP_CHGT_CORRESPONDANCE
                 WHERE NB_REGLES = 1 AND NOT DEJA_CHARGE AND TABLE_COMPLETE = :v_table_complete;

                MERGE INTO ED_UPLOADS.LOG_CHARGEMENT_FICHIER l
                USING (SELECT ID_REGLE, STAGE, NOM_FICHIER
                         FROM ED_UPLOADS.TMP_CHGT_CORRESPONDANCE
                        WHERE NB_REGLES = 1 AND NOT DEJA_CHARGE AND TABLE_COMPLETE = :v_table_complete) s
                   ON l.ID_EXECUTION = :v_run AND l.STAGE = s.STAGE AND l.NOM_FICHIER = s.NOM_FICHIER
                  AND l.TABLE_CIBLE = :v_table_complete
                WHEN MATCHED THEN UPDATE SET
                    STATUT = 'ERREUR', NB_ERREURS = COALESCE(l.NB_ERREURS, 0) + 1, NB_LIGNES_TABLE_FINALE = 0,
                    ECART_LIGNES = l.NB_LIGNES_FICHIER, TABLE_CREEE = FALSE,
                    MESSAGE = :v_code_table || ' : ' || :v_msg_table, DT_FIN = :v_maintenant
                WHEN NOT MATCHED THEN INSERT
                    (ID_EXECUTION, ID_REGLE, STAGE, NOM_FICHIER, TABLE_CIBLE, MODE_CHARGEMENT, MODE_SIMULATION, STATUT,
                     NB_LIGNES_TABLE_FINALE, NB_ERREURS, NB_AVERTISSEMENTS, TABLE_CREEE, MESSAGE, DT_DEBUT, DT_FIN)
                VALUES (:v_run, s.ID_REGLE, s.STAGE, s.NOM_FICHIER, :v_table_complete, :v_mode, :v_dry, 'ERREUR', 0,
                        1, 0, FALSE, :v_code_table || ' : ' || :v_msg_table, :v_maintenant, :v_maintenant);
            END IF;

            DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_CIBLE;
            DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE;
        END FOR;

        -- CSV temporaires issus des XLSX : sous-dossier _conversion_chgt/<id_execution>/ de chaque stage source
        CALL ED_UPLOADS.SP_CHGT_NETTOYER_CONVERSIONS(:v_run);

        -- -------------------------------------------------------------
        -- 4. Clôture de l'exécution
        -- -------------------------------------------------------------
        SELECT COUNT_IF(STATUT IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT', 'A_CHARGER')),
               COUNT_IF(STATUT = 'DEJA_CHARGE'),
               COUNT_IF(STATUT = 'ERREUR'),
               COUNT_IF(STATUT = 'ANNULE'),
               COUNT_IF(STATUT = 'NON_RECONNU'),
               COUNT_IF(STATUT = 'AMBIGU'),
               COALESCE(SUM(NB_AVERTISSEMENTS), 0),
               COALESCE(SUM(NB_LIGNES_TABLE_FINALE), 0)
          INTO :v_nb_charges, :v_nb_deja, :v_nb_erreur, :v_nb_annules, :v_nb_nr, :v_nb_amb, :v_nb_avert, :v_nb_lignes
          FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER
         WHERE ID_EXECUTION = :v_run;

        IF (v_nb_recus = 0) THEN
            v_statut := 'AUCUN_FICHIER';
        ELSEIF (v_dry) THEN
            v_statut := IFF(v_nb_erreur + v_nb_annules + v_nb_nr + v_nb_amb = 0, 'SIMULATION_OK', 'SIMULATION_KO');
        ELSEIF (v_nb_erreur + v_nb_annules + v_nb_nr + v_nb_amb = 0) THEN
            v_statut := IFF(v_nb_avert > 0, 'SUCCES_AVEC_AVERTISSEMENTS', 'SUCCES');
        ELSEIF (v_nb_charges + v_nb_deja > 0) THEN
            v_statut := 'PARTIEL';
        ELSE
            v_statut := 'ECHEC';
        END IF;


        v_resultat := OBJECT_CONSTRUCT(
            'id_execution', v_run, 'run_id', v_run, 'statut', v_statut, 'simulation', v_dry,
            'nb_fichiers_recus', v_nb_recus, 'nb_fichiers_charges', v_nb_charges,
            'nb_fichiers_deja_charges', v_nb_deja, 'nb_fichiers_en_erreur', v_nb_erreur,
            'nb_fichiers_annules', v_nb_annules, 'nb_fichiers_non_reconnus', v_nb_nr,
            'nb_fichiers_ambigus', v_nb_amb, 'nb_avertissements', v_nb_avert,
            'nb_lignes_chargees', v_nb_lignes);

        DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_FICHIERS;
        DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_CORRESPONDANCE;
    EXCEPTION
        WHEN OTHER THEN
            -- Erreur inattendue : fichiers de l'appel encore EN_COURS ou VALIDE passés en ERREUR (sinon la vue
            -- V_CHARGEMENT_EXECUTION montrerait l'appel en cours pour toujours), tables temporaires supprimées,
            -- erreur relancée (visible côté Airflow)
            v_err := SQLERRM;
            ROLLBACK;
            BEGIN
                UPDATE ED_UPLOADS.LOG_CHARGEMENT_FICHIER
                   SET STATUT = 'ERREUR', NB_ERREURS = COALESCE(NB_ERREURS, 0) + 1, NB_LIGNES_TABLE_FINALE = 0,
                       ECART_LIGNES = NB_LIGNES_FICHIER, MODE_SIMULATION = COALESCE(MODE_SIMULATION, :v_dry),
                       MESSAGE = LEFT('Erreur imprevue de SP_CHARGER_FICHIERS : ' || :v_err, 10000),
                       DT_FIN = ED_UPLOADS.FN_CHGT_MAINTENANT()
                 WHERE ID_EXECUTION = :v_run AND STATUT IN ('EN_COURS', 'VALIDE');
            EXCEPTION
                WHEN OTHER THEN
                    NULL;   -- ne pas masquer l'erreur d'origine
            END;
            DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_CIBLE;
            DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_COLONNES_CIBLE;
            -- CSV temporaires issus des XLSX
            BEGIN
                CALL ED_UPLOADS.SP_CHGT_NETTOYER_CONVERSIONS(:v_run);
            EXCEPTION
                WHEN OTHER THEN
                    NULL;
            END;
            DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_FICHIERS;
            DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_CORRESPONDANCE;
            RAISE;
    END;

    -- Échec visible côté Airflow, après avoir tout journalisé
    IF (COALESCE(P_ERREUR_SI_KO, TRUE) AND NOT v_dry AND v_statut IN ('PARTIEL', 'ECHEC')) THEN
        RAISE e_ko;
    END IF;

    RETURN v_resultat;
END;
$$;

-- >>>>>>>>>>>>>>>>>>>> 08_procedure_sp_charger_nouveaux_fichiers.sql >>>>>>>>>>>>>>>>>>>>
-- =====================================================================
-- 08 - SP_CHARGER_NOUVEAUX_FICHIERS : point d'entrée du DAG Airflow (un seul CALL, aucun SQL dans le DAG)
--
-- Les fichiers arrivent directement à la racine du stage (ou d'un dossier de base, voir P_STAGE).
-- À chaque passage, la procédure :
--
--   1. liste le stage (LIST), sans les sous-dossiers archives/ et _conversion_chgt/ ;
--   2. garde les fichiers qui correspondent à au moins une règle active de META_CHARGEMENT_FICHIER
--      (même correspondance que SP_CHARGER_FICHIERS) ; les autres fichiers ne sont pas touchés ;
--   3. décide pour chaque fichier, d'après LOG_CHARGEMENT_FICHIER (appels réels, hors simulation) :
--        - jamais chargé avec succès                       -> à charger
--        - dernier état en erreur (ERREUR, NON_RECONNU, AMBIGU, ANNULE) -> à charger de nouveau
--        - déjà chargé, mais redéposé depuis (date de dépôt du fichier après le début de ce chargement)
--                                                           -> à charger (nouvelle version du fichier)
--        - déjà chargé et pas redéposé : le déplacement vers archives/ a échoué la dernière fois
--                                                           -> pas rechargé, seulement archivé ;
--   4. appelle SP_CHARGER_FICHIERS avec la liste (inchangée, P_FORCER = TRUE : un fichier encore
--      présent à la racine est une nouvelle version, même en mode APPEND) ;
--   5. déplace chaque fichier chargé avec succès vers archives/AAAAMMJJ/<id_execution>/ (COPY FILES puis
--      REMOVE), après le chargement seulement. Un fichier en erreur reste à la racine : il est repris au
--      passage suivant. Le chemin d'archive (ou l'échec du déplacement) est noté dans
--      LOG_CHARGEMENT_FICHIER.CHEMIN_RANGEMENT.
--
-- Paramètres :
--   P_STAGE        'BD.SCHEMA.STAGE' (sans @), ou 'BD.SCHEMA.STAGE/dossier' pour ne traiter qu'un dossier
--                  du stage (ses archives vont alors dans dossier/archives/). Les PATTERN_FICHIER des règles
--                  restent relatifs à la racine du stage.
--   P_DRY_RUN      TRUE = simulation : liste et contrôles complets, aucune écriture en table finale,
--                  aucun fichier déplacé
--   P_ERREUR_SI_KO TRUE = exception -20001 si un fichier est encore en erreur, -20004 si un déplacement
--                  a échoué (la tâche Airflow passe en échec, tout est déjà journalisé)
--   P_FORCER       TRUE = charge tous les fichiers présents qui ont une règle, sans regarder les logs :
--                  un fichier déjà chargé (dont seul l'archivage restait à faire) est rechargé
--
-- Retour : VARIANT {statut, id_execution, nb_fichiers_stage, nb_fichiers_a_charger, nb_fichiers_charges,
--                   nb_fichiers_en_erreur, nb_fichiers_archives, nb_deplacements_ko, ..., chargement: <JSON
--                   de SP_CHARGER_FICHIERS>}
--   statut AUCUN_FICHIER : rien à faire (aucune erreur).
--
-- Prérequis : sql/01 à sql/04 déployés (sql/01 ajoute la colonne CHEMIN_RANGEMENT). Le rôle doit pouvoir
-- lister, lire, écrire et supprimer sur le stage (LIST, COPY FILES, REMOVE).
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA ED_UPLOADS;

-- Colonne du chemin d'archive (aussi dans sql/01, pour une installation neuve)
ALTER TABLE ED_UPLOADS.LOG_CHARGEMENT_FICHIER ADD COLUMN IF NOT EXISTS CHEMIN_RANGEMENT VARCHAR(2000);

-- ---------------------------------------------------------------------
-- Texte -> expression régulière qui ne reconnaît que ce texte (pour REMOVE ... PATTERN).
-- Chaque caractère spécial est mis entre crochets ([.] [(] ...). ] ^ et \ deviennent . (n'importe quel
-- caractère) : ils sont rares dans un nom de fichier et l'expression reste ancrée sur le nom complet.
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION FN_CHGT_REGEX_EXACTE(P_TEXTE VARCHAR)
RETURNS VARCHAR
AS
$$
    REPLACE(
        REGEXP_REPLACE(TRANSLATE(P_TEXTE, ']^' || CHR(92), CHR(1) || CHR(1) || CHR(1)),
                       '([.$*+?(){}|[])', '[\\1]'),
        CHR(1), '.')
$$;

CREATE OR REPLACE PROCEDURE SP_CHARGER_NOUVEAUX_FICHIERS(
    P_STAGE        VARCHAR,
    P_DRY_RUN      BOOLEAN DEFAULT FALSE,
    P_ERREUR_SI_KO BOOLEAN DEFAULT TRUE,
    P_FORCER       BOOLEAN DEFAULT FALSE
)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    e_ko          EXCEPTION (-20001, 'SP_CHARGER_NOUVEAUX_FICHIERS : au moins un fichier en erreur (laisse a la racine du stage, repris au prochain passage). Voir V_CHARGEMENT_EXECUTION, LOG_CHARGEMENT_FICHIER et LOG_CHARGEMENT_ERREUR (derniere execution).');
    e_param       EXCEPTION (-20003, 'SP_CHARGER_NOUVEAUX_FICHIERS : P_STAGE doit valoir BD.SCHEMA.STAGE ou BD.SCHEMA.STAGE/dossier (sans @, dossier en lettres, chiffres, _ - /).');
    e_deplacement EXCEPTION (-20004, 'SP_CHARGER_NOUVEAUX_FICHIERS : fichiers charges, mais au moins un deplacement vers archives/ en echec. Voir LOG_CHARGEMENT_FICHIER.CHEMIN_RANGEMENT (derniere execution).');
    e_stage       EXCEPTION (-20005, 'SP_CHARGER_NOUVEAUX_FICHIERS : stage introuvable ou non visible par le role (SHOW STAGES).');

    v_dry         BOOLEAN;
    v_forcer      BOOLEAN;
    v_saisie      VARCHAR;
    v_stage       VARCHAR;      -- BD.SCHEMA.STAGE en majuscules (comme dans les logs)
    v_base        VARCHAR;      -- dossier de base avec / final, '' = racine du stage
    v_archives    VARCHAR;      -- v_base || 'archives/'
    v_nb_stages   INTEGER;
    v_type_stage  VARCHAR;
    v_url         VARCHAR;
    v_sql         VARCHAR;
    v_err         VARCHAR;
    v_jour        VARCHAR;

    v_liste       ARRAY;
    v_res         VARIANT;
    v_run         VARCHAR;

    -- Fichier en cours de déplacement
    v_fichier     VARCHAR;
    v_id_rang     VARCHAR;      -- appel dont le fichier est issu (archives/AAAAMMJJ/<id>/)
    v_relatif     VARCHAR;      -- chemin sous v_base
    v_dossier     VARCHAR;      -- dossier d'archive (sous la racine du stage, / final)
    v_conflit     BOOLEAN;
    v_nb_suppr    INTEGER;
    v_chemin      VARCHAR;

    -- Bilan
    v_nb_stage    INTEGER DEFAULT 0;
    v_nb_sans     INTEGER DEFAULT 0;
    v_sans_regle  ARRAY;
    v_nb_a_charg  INTEGER DEFAULT 0;
    v_nb_a_arch   INTEGER DEFAULT 0;
    v_nb_charges  INTEGER DEFAULT 0;
    v_nb_erreur   INTEGER DEFAULT 0;
    v_nb_annules  INTEGER DEFAULT 0;
    v_nb_avert    INTEGER DEFAULT 0;
    v_nb_lignes   INTEGER DEFAULT 0;
    v_nb_archives INTEGER DEFAULT 0;
    v_nb_depl_ko  INTEGER DEFAULT 0;
    v_statut      VARCHAR;
    v_resultat    VARIANT;

    rs_deplacer   RESULTSET;
BEGIN
    v_dry    := COALESCE(P_DRY_RUN, FALSE);
    v_forcer := COALESCE(P_FORCER, FALSE);

    -- -----------------------------------------------------------------
    -- 0. Paramètre P_STAGE : BD.SCHEMA.STAGE[/dossier]
    -- -----------------------------------------------------------------
    v_saisie := TRIM(LTRIM(TRIM(COALESCE(P_STAGE, '')), '@'));
    v_stage  := UPPER(SPLIT_PART(v_saisie, '/', 1));
    v_base   := TRIM(SUBSTR(v_saisie, LENGTH(SPLIT_PART(v_saisie, '/', 1)) + 2), '/');
    IF (NOT REGEXP_LIKE(v_stage, '[A-Z0-9_$]+[.][A-Z0-9_$]+[.][A-Z0-9_$]+')
        OR NOT REGEXP_LIKE(v_base, '[A-Za-z0-9_/-]*') OR CONTAINS(v_base, '//')) THEN
        RAISE e_param;
    END IF;
    v_base     := IFF(v_base = '', '', v_base || '/');
    v_archives := v_base || 'archives/';

    BEGIN
        -- -------------------------------------------------------------
        -- 1. Type du stage (interne / externe) : sert à retrouver le chemin relatif dans la sortie de LIST
        -- -------------------------------------------------------------
        v_sql := 'SHOW STAGES LIKE ' || ED_UPLOADS.FN_CHGT_LITTERAL(SPLIT_PART(v_stage, '.', 3))
              || ' IN SCHEMA ' || SPLIT_PART(v_stage, '.', 1) || '.' || SPLIT_PART(v_stage, '.', 2);
        EXECUTE IMMEDIATE :v_sql;
        SELECT COUNT(*), MAX("type"), MAX("url")
          INTO :v_nb_stages, :v_type_stage, :v_url
          FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
         WHERE UPPER("name") = SPLIT_PART(:v_stage, '.', 3);
        IF (v_nb_stages <> 1) THEN
            RAISE e_stage;
        END IF;
        -- Stage externe : LIST rend l'URL complète (s3://bucket/chemin/...) ; stage interne : nom_du_stage/chemin
        v_url := IFF(STARTSWITH(UPPER(v_type_stage), 'EXTERNAL'), RTRIM(TRIM(v_url), '/') || '/', NULL);

        -- -------------------------------------------------------------
        -- 2. Contenu du stage (ou du dossier de base)
        -- -------------------------------------------------------------
        v_sql := 'LIST @' || v_stage || IFF(v_base = '', '', '/' || v_base);
        EXECUTE IMMEDIATE :v_sql;
        CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_NF_LISTE AS
            SELECT x.*,
                   -- Exclus : archives, CSV temporaires des XLSX, marqueurs de dossier, chemin non interprété
                   (NOM_FICHIER IS NULL
                    OR NOT STARTSWITH(NOM_FICHIER, :v_base)
                    OR STARTSWITH(NOM_FICHIER, :v_archives)
                    OR REGEXP_LIKE(NOM_FICHIER, '(.*/)?_conversion_chgt/.*')
                    OR ENDSWITH(NOM_FICHIER, '/')) AS EXCLU
              FROM (SELECT "name" AS NOM_LISTE,
                           "size" AS TAILLE,
                           IFF(:v_url IS NULL,
                               SUBSTR("name", POSITION('/' IN "name") + 1),
                               IFF(STARTSWITH(LOWER("name"), LOWER(:v_url)), SUBSTR("name", LENGTH(:v_url) + 1), NULL))
                                AS NOM_FICHIER,
                           -- LIST : 'Wed, 25 Dec 2026 10:00:00 GMT' -> heure de Paris, comme les dates des logs
                           CONVERT_TIMEZONE('UTC', 'Europe/Paris',
                               TRY_TO_TIMESTAMP_NTZ(REPLACE("last_modified", ' GMT', ''), 'DY, DD MON YYYY HH24:MI:SS')) AS DT_DEPOT
                      FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))) x;

        SELECT COUNT_IF(NOT EXCLU) INTO :v_nb_stage FROM ED_UPLOADS.TMP_CHGT_NF_LISTE;

        -- -------------------------------------------------------------
        -- 3. Règle de chaque fichier et décision d'après les logs
        -- -------------------------------------------------------------
        CREATE OR REPLACE TEMPORARY TABLE ED_UPLOADS.TMP_CHGT_NF_FICHIERS AS
            WITH F AS (
                SELECT l.NOM_FICHIER, l.DT_DEPOT,
                       COUNT(r.ID_REGLE) AS NB_REGLES
                  FROM ED_UPLOADS.TMP_CHGT_NF_LISTE l
                  LEFT JOIN ED_UPLOADS.META_CHARGEMENT_FICHIER r
                         ON COALESCE(r.ACTIF, TRUE)
                        AND UPPER(LTRIM(TRIM(r.NOM_STAGE), '@')) = :v_stage
                        AND REGEXP_LIKE(l.NOM_FICHIER, r.PATTERN_FICHIER)
                 WHERE NOT l.EXCLU
                 GROUP BY l.NOM_FICHIER, l.DT_DEPOT
            ),
            -- Dernier chargement réussi de chaque fichier (appel réel)
            OK AS (
                SELECT NOM_FICHIER, ID_EXECUTION, DT_DEBUT
                  FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER
                 WHERE STAGE = :v_stage
                   AND STATUT IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT')
                   AND NOT COALESCE(MODE_SIMULATION, FALSE)
                QUALIFY ROW_NUMBER() OVER (PARTITION BY NOM_FICHIER ORDER BY DT_DEBUT DESC) = 1
            )
            SELECT F.NOM_FICHIER, F.DT_DEPOT, F.NB_REGLES,
                   OK.ID_EXECUTION AS ID_EXECUTION_OK, OK.DT_DEBUT AS DT_DEBUT_OK,
                   CASE WHEN F.NB_REGLES = 0 THEN 'SANS_REGLE'
                        -- Chargé avec succès et pas redéposé depuis : seulement l'archivage à reprendre (sauf forçage)
                        WHEN NOT :v_forcer AND OK.DT_DEBUT IS NOT NULL AND F.DT_DEPOT IS NOT NULL AND F.DT_DEPOT <= OK.DT_DEBUT THEN 'A_ARCHIVER'
                        ELSE 'A_CHARGER'
                   END AS DECISION,
                   CAST(NULL AS VARCHAR(30))   AS STATUT_FINAL,
                   CAST(NULL AS VARCHAR(36))   AS ID_EXECUTION_FINAL
              FROM F
              LEFT JOIN OK ON OK.NOM_FICHIER = F.NOM_FICHIER;

        SELECT COUNT_IF(DECISION = 'SANS_REGLE'), COUNT_IF(DECISION = 'A_CHARGER'), COUNT_IF(DECISION = 'A_ARCHIVER'),
               ARRAY_SLICE(ARRAY_AGG(IFF(DECISION = 'SANS_REGLE', NOM_FICHIER, NULL)) WITHIN GROUP (ORDER BY NOM_FICHIER), 0, 20)
          INTO :v_nb_sans, :v_nb_a_charg, :v_nb_a_arch, :v_sans_regle
          FROM ED_UPLOADS.TMP_CHGT_NF_FICHIERS;

        -- -------------------------------------------------------------
        -- 4. Chargement : SP_CHARGER_FICHIERS, inchangée
        --    P_ERREUR_SI_KO = FALSE pour toujours recevoir son JSON ; l'erreur est levée plus bas, après l'archivage
        --    P_FORCER = TRUE : un fichier encore présent à la racine est une nouvelle version (mode APPEND compris)
        -- -------------------------------------------------------------
        IF (v_nb_a_charg > 0) THEN
            SELECT ARRAY_AGG('@' || :v_stage || '/' || NOM_FICHIER) WITHIN GROUP (ORDER BY NOM_FICHIER)
              INTO :v_liste
              FROM ED_UPLOADS.TMP_CHGT_NF_FICHIERS
             WHERE DECISION = 'A_CHARGER';
            CALL ED_UPLOADS.SP_CHARGER_FICHIERS(:v_liste, NULL, :v_dry, FALSE, TRUE);
            SELECT $1 INTO :v_res FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
            v_run := v_res:id_execution::VARCHAR;

            UPDATE ED_UPLOADS.TMP_CHGT_NF_FICHIERS t
               SET STATUT_FINAL = l.STATUT, ID_EXECUTION_FINAL = l.ID_EXECUTION
              FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER l
             WHERE l.ID_EXECUTION = :v_run AND l.STAGE = :v_stage AND l.NOM_FICHIER = t.NOM_FICHIER
               AND t.DECISION = 'A_CHARGER';
        END IF;

        -- -------------------------------------------------------------
        -- 5. Archivage des fichiers chargés (jamais en simulation) : COPY FILES puis REMOVE
        -- -------------------------------------------------------------
        IF (NOT v_dry) THEN
            v_jour := TO_CHAR(ED_UPLOADS.FN_CHGT_MAINTENANT(), 'YYYYMMDD');
            rs_deplacer := (SELECT NOM_FICHIER,
                                   IFF(DECISION = 'A_ARCHIVER', ID_EXECUTION_OK, ID_EXECUTION_FINAL) AS ID_EXECUTION_RANGEMENT
                              FROM ED_UPLOADS.TMP_CHGT_NF_FICHIERS
                             WHERE DECISION = 'A_ARCHIVER'
                                OR (DECISION = 'A_CHARGER' AND STATUT_FINAL IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT'))
                             ORDER BY NOM_FICHIER);
            FOR d IN rs_deplacer DO
                v_fichier := d.NOM_FICHIER;
                v_id_rang := d.ID_EXECUTION_RANGEMENT;
                v_relatif := SUBSTR(v_fichier, LENGTH(v_base) + 1);
                v_dossier := v_archives || v_jour || '/' || v_id_rang || '/';
                v_chemin  := NULL;
                BEGIN
                    v_sql := 'COPY FILES INTO @' || v_stage || '/' || v_dossier
                          || ' FROM @' || v_stage || IFF(v_base = '', '', '/' || RTRIM(v_base, '/'))
                          || ' FILES = (' || ED_UPLOADS.FN_CHGT_LITTERAL(v_relatif) || ')';
                    EXECUTE IMMEDIATE :v_sql;

                    -- REMOVE @stage/chemin supprime tout ce qui commence par ce chemin : si un autre objet du stage
                    -- commence pareil (ex. clients.csv et clients.csv.old), suppression par expression exacte
                    SELECT COUNT(*) > 0 INTO :v_conflit
                      FROM ED_UPLOADS.TMP_CHGT_NF_LISTE
                     WHERE NOM_FICHIER <> :v_fichier AND STARTSWITH(NOM_FICHIER, :v_fichier);
                    IF (v_conflit) THEN
                        v_sql := 'REMOVE @' || v_stage || IFF(v_base = '', '', '/' || RTRIM(v_base, '/'))
                              || ' PATTERN = ' || ED_UPLOADS.FN_CHGT_LITTERAL('(.*/)?' || ED_UPLOADS.FN_CHGT_REGEX_EXACTE(v_fichier));
                    ELSE
                        v_sql := 'REMOVE ' || ED_UPLOADS.FN_CHGT_LITTERAL('@' || v_stage || '/' || v_fichier);
                    END IF;
                    EXECUTE IMMEDIATE :v_sql;
                    SELECT COUNT(*) INTO :v_nb_suppr FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

                    IF (v_nb_suppr = 1) THEN
                        v_chemin := '@' || v_stage || '/' || v_dossier || v_relatif;
                        v_nb_archives := v_nb_archives + 1;
                    ELSE
                        v_chemin := 'ECHEC DEPLACEMENT : copie dans @' || v_stage || '/' || v_dossier || ', mais '
                                 || v_nb_suppr || ' fichier(s) supprime(s) au lieu de 1 a la racine';
                        v_nb_depl_ko := v_nb_depl_ko + 1;
                    END IF;
                EXCEPTION
                    WHEN OTHER THEN
                        v_err := SQLERRM;
                        v_chemin := LEFT('ECHEC DEPLACEMENT vers @' || v_stage || '/' || v_dossier || ' : ' || v_err, 2000);
                        v_nb_depl_ko := v_nb_depl_ko + 1;
                END;

                UPDATE ED_UPLOADS.LOG_CHARGEMENT_FICHIER
                   SET CHEMIN_RANGEMENT = :v_chemin
                 WHERE ID_EXECUTION = :v_id_rang AND STAGE = :v_stage AND NOM_FICHIER = :v_fichier;
            END FOR;
        END IF;

        -- -------------------------------------------------------------
        -- 6. Bilan (état final de chaque fichier)
        -- -------------------------------------------------------------
        SELECT COUNT_IF(STATUT_FINAL IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT')),
               COUNT_IF(STATUT_FINAL IN ('ERREUR', 'NON_RECONNU', 'AMBIGU')),
               COUNT_IF(STATUT_FINAL = 'ANNULE')
          INTO :v_nb_charges, :v_nb_erreur, :v_nb_annules
          FROM ED_UPLOADS.TMP_CHGT_NF_FICHIERS
         WHERE DECISION = 'A_CHARGER';

        SELECT COALESCE(SUM(l.NB_AVERTISSEMENTS), 0), COALESCE(SUM(l.NB_LIGNES_TABLE_FINALE), 0)
          INTO :v_nb_avert, :v_nb_lignes
          FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER l
          JOIN ED_UPLOADS.TMP_CHGT_NF_FICHIERS t
            ON l.ID_EXECUTION = t.ID_EXECUTION_FINAL AND l.STAGE = :v_stage AND l.NOM_FICHIER = t.NOM_FICHIER;

        IF (v_nb_a_charg = 0 AND v_nb_a_arch = 0) THEN
            v_statut := 'AUCUN_FICHIER';
        ELSEIF (v_dry) THEN
            v_statut := COALESCE(v_res:statut::VARCHAR, 'SIMULATION_OK');
        ELSEIF (v_nb_erreur + v_nb_annules = 0) THEN
            v_statut := IFF(v_nb_avert > 0 OR v_nb_depl_ko > 0, 'SUCCES_AVEC_AVERTISSEMENTS', 'SUCCES');
        ELSEIF (v_nb_charges > 0) THEN
            v_statut := 'PARTIEL';
        ELSE
            v_statut := 'ECHEC';
        END IF;

        v_resultat := OBJECT_CONSTRUCT(
            'statut', v_statut, 'simulation', v_dry, 'forcer', v_forcer,
            'stage', v_stage, 'dossier', v_base,
            'id_execution', v_res:id_execution::VARCHAR,
            'nb_fichiers_stage', v_nb_stage,
            'nb_fichiers_sans_regle', v_nb_sans, 'fichiers_sans_regle', v_sans_regle,
            'nb_fichiers_a_charger', v_nb_a_charg,
            'nb_fichiers_charges', v_nb_charges,
            'nb_fichiers_en_erreur', v_nb_erreur,
            'nb_fichiers_annules', v_nb_annules,
            'nb_fichiers_a_archiver_seulement', v_nb_a_arch,
            'nb_fichiers_archives', v_nb_archives,
            'nb_deplacements_ko', v_nb_depl_ko,
            'nb_avertissements', v_nb_avert,
            'nb_lignes_chargees', v_nb_lignes,
            'chargement', v_res);

        DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_NF_LISTE;
        DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_NF_FICHIERS;
    EXCEPTION
        WHEN OTHER THEN
            -- Erreur inattendue (stage, droits, LIST...) : tables de session supprimées, erreur relancée
            -- (visible côté Airflow). Les fichiers restent à la racine et seront repris.
            DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_NF_LISTE;
            DROP TABLE IF EXISTS ED_UPLOADS.TMP_CHGT_NF_FICHIERS;
            RAISE;
    END;

    -- Échec visible côté Airflow, après chargement, journalisation et archivage
    IF (COALESCE(P_ERREUR_SI_KO, TRUE) AND NOT v_dry) THEN
        IF (v_statut IN ('PARTIEL', 'ECHEC')) THEN
            RAISE e_ko;
        ELSEIF (v_nb_depl_ko > 0) THEN
            RAISE e_deplacement;
        END IF;
    END IF;

    RETURN v_resultat;
END;
$$;

-- >>>>>>>>>>>>>>>>>>>> 05_exemple_utilisation.sql (en commentaire) >>>>>>>>>>>>>>>>>>>>
-- -- =====================================================================
-- -- 05 - Exemple d'utilisation
-- -- Stages, tables et fichiers ci-dessous : exemples à remplacer.
-- -- Jeu de test complet et prêt à lancer : tests/01_deposer_fichiers.sql puis tests/02_executer_tests.sql
-- -- =====================================================================
-- USE DATABASE BD_LEGACY_SDD_C3;
-- USE SCHEMA ED_UPLOADS;
-- 
-- -- 1) Déclarer une règle
-- --    Cas courant (CSV ';', en-tête en ligne 1, table remplacée) : 3 valeurs suffisent.
-- INSERT INTO ED_UPLOADS.META_CHARGEMENT_FICHIER (NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE)
-- VALUES ('BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT', 'clients_[0-9]{8}[.]csv', 'ED_UPLOADS.CLIENT');
-- 
-- -- XLSX : feuille "Export", deux lignes de titre puis l'en-tête (en-tête en ligne 3)
-- INSERT INTO ED_UPLOADS.META_CHARGEMENT_FICHIER (NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE, LIGNE_ENTETE, FEUILLE_XLSX)
-- VALUES ('BD_LEGACY_SDD_C3.BSPOC.STG_FINANCE', 'budget/budget_.*[.]xlsx', 'ED_UPLOADS.BUDGET', 3, 'Export');
-- 
-- -- Sans en-tête, tabulation, ajout (APPEND) : colonnes du fichier = colonnes de la table, dans l'ordre
-- INSERT INTO ED_UPLOADS.META_CHARGEMENT_FICHIER
--     (NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE, SEPARATEUR, LIGNE_ENTETE, MODE_CHARGEMENT, COMMENTAIRE)
-- VALUES ('BD_LEGACY_SDD_C3.BSPOC.STG_STOCK', 'mvt_.*[.]txt', 'ED_UPLOADS.MOUVEMENT_STOCK', 'TAB', 0, 'APPEND', 'Mouvements de stock');
-- 
-- -- Réglages rares dans OPTIONS (JSON). Snowflake refuse PARSE_JSON dans VALUES : utiliser INSERT ... SELECT.
-- INSERT INTO ED_UPLOADS.META_CHARGEMENT_FICHIER (NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE, OPTIONS)
-- SELECT 'BD_LEGACY_SDD_C3.BSPOC.STG_FINANCE', 'compta/ecritures_.*[.]csv', 'ED_UPLOADS.ECRITURE',
--        PARSE_JSON('{"encodage": "WINDOWS1252", "separateur_decimal": ",", "format_date": "DD/MM/YYYY"}');
-- 
-- -- Modifier une règle existante : un seul réglage
-- UPDATE ED_UPLOADS.META_CHARGEMENT_FICHIER
--    SET OPTIONS = OBJECT_INSERT(COALESCE(OPTIONS, OBJECT_CONSTRUCT()), 'valeurs_null', 'NULL|N/A', TRUE)
--  WHERE TABLE_CIBLE = 'ED_UPLOADS.ECRITURE';
-- 
-- -- Voir les règles avec leurs valeurs effectives (valeurs par défaut appliquées)
-- SELECT ID_REGLE, ACTIF, NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE,
--        COALESCE(SEPARATEUR, ';')                                     AS SEPARATEUR,
--        COALESCE(LIGNE_ENTETE, 1)                                     AS LIGNE_ENTETE,
--        COALESCE(MODE_CHARGEMENT, 'OVERWRITE')                        AS MODE_CHARGEMENT,
--        FEUILLE_XLSX,
--        COALESCE(OPTIONS:encodage::VARCHAR, 'UTF8')                   AS ENCODAGE,
--        COALESCE(OPTIONS:separateur_decimal::VARCHAR, '.')            AS SEPARATEUR_DECIMAL,
--        COALESCE(OPTIONS:format_date::VARCHAR, 'AUTO')                AS FORMAT_DATE,
--        OPTIONS,
--        COMMENTAIRE
--   FROM ED_UPLOADS.META_CHARGEMENT_FICHIER
--  ORDER BY ID_REGLE;
-- 
-- -- 2) Simulation : tous les contrôles, aucune écriture en table finale
-- CALL ED_UPLOADS.SP_CHARGER_FICHIERS(
--     ARRAY_CONSTRUCT('@BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT/clients_20261216.csv',
--                     '@BD_LEGACY_SDD_C3.BSPOC.STG_FINANCE/budget/budget_2026_12.xlsx'),
--     NULL,    -- P_STAGE (stage par défaut des chemins relatifs)
--     TRUE);   -- P_DRY_RUN
-- 
-- -- 3) Chargement réel (appel type Airflow : la liste arrive en JSON)
-- CALL ED_UPLOADS.SP_CHARGER_FICHIERS(
--     PARSE_JSON('["@BD_LEGACY_SDD_C3.BSPOC.STG_CLIENT/clients_20261216.csv",
--                  "@BD_LEGACY_SDD_C3.BSPOC.STG_FINANCE/budget/budget_2026_12.xlsx"]')::ARRAY);
-- --   succès : JSON {id_execution, statut, nb_fichiers_charges, nb_lignes_chargees, ...}
-- --   échec  : exception -20001 (la tâche Airflow échoue) après journalisation complète ;
-- --            P_ERREUR_SI_KO = FALSE (4e paramètre) pour toujours recevoir le JSON.
-- --   P_FORCER = TRUE (5e paramètre) : recharge en APPEND un fichier déjà chargé.
-- 
-- -- Formes acceptées pour chaque élément de la liste :
-- --   '@BD.SCHEMA.STAGE/chemin/fichier.csv'                          (recommandé)
-- --   {"stage": "BD.SCHEMA.STAGE", "fichier": "chemin/fichier.csv"}
-- --   'chemin/fichier.csv'                                           (relatif : utilise P_STAGE)
-- 
-- -- 4) Suivi
-- -- Dernières exécutions (vue calculée depuis LOG_CHARGEMENT_FICHIER)
-- SELECT ID_EXECUTION, DT_DEBUT, STATUT, NB_FICHIERS_RECUS, NB_FICHIERS_CHARGES, NB_FICHIERS_EN_ERREUR,
--        NB_FICHIERS_ANNULES, NB_LIGNES_CHARGEES, DUREE_SECONDES
--   FROM ED_UPLOADS.V_CHARGEMENT_EXECUTION
--  ORDER BY DT_DEBUT DESC
--  LIMIT 20;
-- 
-- -- Fichiers d'une exécution : lignes présentes dans le fichier vs lignes écrites en table finale
-- SELECT NOM_FICHIER, TABLE_CIBLE, STATUT, NB_LIGNES_FICHIER, NB_LIGNES_TABLE_TEMPORAIRE, NB_LIGNES_TABLE_FINALE,
--        ECART_LIGNES, NB_ERREURS, NB_AVERTISSEMENTS, MESSAGE
--   FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER
--  WHERE ID_EXECUTION = '<ID_EXECUTION>'
--  ORDER BY DT_DEBUT;
-- 
-- -- Erreurs et avertissements d'une exécution
-- SELECT NOM_FICHIER, NIVEAU, CODE_ANOMALIE, COLONNE, NB_LIGNES, NUMERO_LIGNE, EXEMPLE_VALEUR, MESSAGE
--   FROM ED_UPLOADS.LOG_CHARGEMENT_ERREUR
--  WHERE ID_EXECUTION = '<ID_EXECUTION>'
--  ORDER BY ID_ANOMALIE;
-- 
-- -- Dernier statut connu de chaque fichier
-- SELECT *
--   FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER
-- QUALIFY ROW_NUMBER() OVER (PARTITION BY STAGE, NOM_FICHIER ORDER BY DT_DEBUT DESC) = 1
--  ORDER BY DT_DEBUT DESC;
-- 
-- -- Fichiers déjà chargés (pour qu'Airflow ne les renvoie pas)
-- SELECT STAGE, NOM_FICHIER, TABLE_CIBLE, MAX(DT_FIN) AS DT_DERNIER_CHARGEMENT
--   FROM ED_UPLOADS.LOG_CHARGEMENT_FICHIER
--  WHERE STATUT IN ('CHARGE', 'CHARGE_AVEC_AVERTISSEMENT')
--  GROUP BY STAGE, NOM_FICHIER, TABLE_CIBLE;
