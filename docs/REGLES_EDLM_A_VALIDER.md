# Règles EDLM : points à valider

Script : [`sql/07_regles_fichiers_edlm.sql`](../sql/07_regles_fichiers_edlm.sql), généré depuis `Fichiers_Sources_EDLM_20261224_rapprochement.xlsx` (feuille Feuil2, toutes les lignes, y compris celles masquées dans Excel). Il n'a pas été exécuté.

**55 règles**, une par table ED_UPLOADS de C3 (50 actives, 5 inactives). Les numéros de ligne cités sont ceux du fichier Excel.

## 1. À renseigner avant de lancer

- **Stage :** `SET STAGE_EDLM`, en haut du script. Le fichier source ne dit pas où arrivent les fichiers.
- **Sous-dossier :** `SET DOSSIER_EDLM` (par exemple `'edlm/'`), ou `''` si les fichiers sont à la racine du stage.

Le reste a une valeur partout : `LIGNE_ENTETE = 1` (en-tête en première ligne, rien d'autre dans le fichier source), mode `OVERWRITE`, aucune `OPTIONS`.

## 2. Points à valider règle par règle

- **Séparateur des CSV (15 règles) :** `;` mis par défaut, à vérifier sur un fichier de chaque. `REF_FOURNISSEUR`, `REF_REFERENTIEL_COLLECTIVITE`, `REF_ACCREDITATION_DET`, `REF_CONTRAT_ADICT`, `REF_EXPORT_CNT`, `REF_GAD`, `REF_GDA_ADMIN_ADICT`, `POC_POINT_INSPECTNEWREF`, `KATI_EXPORT_INCIDENT`, `EXPORT_SITES_ATVC`, `MADABO`, `REF_CLIENT_ATVC`, `COMPTAGE_V12_GMAO`, `STATUT_COMMUNES`, `POC_LISTE_DE_COMMUNE_SIPR_NEW_REF`. Les XLSX n'ont pas besoin de séparateur.
- **Motifs généralisés sur la date à partir d'un seul nom connu (5) :** fichiers hebdomadaires dont le nom porte une date. `REF_ACCREDITATION_DET` : `sofit_accreditation_export_DETENTEUR_CONTRAT_FOURNITURE_[0-9]{8}-[0-9]{6}[.]csv`; `REF_CONTRAT_ADICT` : `acr-accreditations-[0-9]{4}-[0-9]{2}-[0-9]{2}-CONTRAT[.]csv`; `REF_EXPORT_CNT` : `cnt_reporting_[0-9]{4}-[0-9]{2}-[0-9]{2}[.]csv`; `REF_GDA_ADMIN_ADICT` : `acr-accreditations-[0-9]{4}-[0-9]{2}-[0-9]{2}-ADMIN[.]csv`; `REF_USER_API` : `OKTA_ADICT_[0-9]{8}[.]xlsx`.
- **Noms qui changent sans règle claire (4) :** le motif ne reconnaît que les noms déjà vus ; une convention de nommage est à fixer avec le métier.
  - `CHGT_CPT_AJOUT_MANUEL1` : 2610 Ajout manuel matdef.xlsx ; 2026-11_Ajout liste manuelle  ADES AOP Analyse Franck ITG SE IDF.xlsx
  - `CHGT_CPT_RETRAIT_MANUEL1` : 2610 Matdef retrait.xlsx ; MATDEF 2611 a retirer.xlsx
  - `AOPQUM_DDEC_LISTE_ENV_PRESTA` : Liste traitement transmises - Full (5).xlsx ; Liste traitement transmises - Full (1) 1.xlsx
  - `COMPTAGE_V12_GMAO` : Comptage_v1.2_20240810.csv ; Rapport 1.csv
- **`COMPTAGE_V12_GMAO` :** deux projets Dataiku (BSHG et PAP) alimentent la même table avec deux fichiers différents. En `OVERWRITE`, le dernier arrivé remplace l'autre. Le motif `Rapport 1.csv` est aussi très générique.
- **Mode à confirmer :** `MADABO`, où la table a 21 357 lignes de plus que le dernier fichier (un `APPEND` est possible), et `COMPTAGE_V12_GMAO`, qui n'a pas de comptage. Partout ailleurs, la table a autant de lignes que le dernier fichier, ou moins quand le dernier fichier n'est pas encore chargé : `OVERWRITE`.
- **`ARRETESICOLOCCOMMUNES_CRAC` :** le nom est mal encodé dans le fichier source (`ArrÃªtÃ© SiColoc ...`). Le motif accepte `Arrêté` et `ArrÃªtÃ©`.
- **Noms datés chargés une seule fois :** `TABLE_REF_REGION_20220415.xlsx`, `TABLE_REF_FABRICANT_20220426.xlsx`, `TABLE_REF_TYPE_EMETTEUR_20220530.xlsx`, `TABLE_REF_CODE_INSEE_AI_20230503.xlsx`, `TABLE_REF_COMMUNE_REGION_20210728.xlsx`, `Chantier RADIO SUPERR - SUP QM-20230616.xlsx`, `sipr-depl-20240202-0958.xlsx` et `01082023-TABLE STATUT COMMUNES-NAT-v1.csv` gardent un motif exact. Une nouvelle version avec une autre date ne serait pas reconnue (`NON_RECONNU`).
- **`POC_POINT_INSPECTNEWREF` :** le nom contient le mois (`PointInspect_Juin2026.csv`). Le motif est exact, à généraliser si le nom change chaque mois.

## 3. Règles inactives (`ACTIF = FALSE`)

Ces datasets sont « Plus utile, supprimé » mais ont encore une table : `AOPQUM_DDEC_LISTE_PRIO_INJECTION`, `AOPQUM_POC_CHANTIER_RADIO`, `AOPQUM_DDEC_EQUIPE`, `AOPQUM_POC_PER2022_OLD`, `AOPQUM_DDEC_CN_ZONE_PROFIL`.

## 4. Doublons du fichier source

Le même dataset apparaît sur plusieurs lignes, souvent dans plusieurs projets Dataiku. Il n'y a qu'une règle par table.

| Table | Lignes | Remarque |
| --- | --- | --- |
| `MATDEF_SEUIL_INDICA_1` | 6, 7 |  |
| `STOCK_MATDEF` | 14, 26, 33 | zones : SUVI_MATDEF / SUVI MATDEF |
| `AOPQUM_POC_CALIBRE` | 15, 18, 29 |  |
| `AOPQUM_POC_CFAB` | 16, 19, 28 |  |
| `ZOOM_PB_OMNI_V3` | 17, 24, 25, 32 |  |
| `ARRETESICOLOCCOMMUNES_CRAC` | 20, 31 | zones : POC_PERF: SuiviDep_C/Incidents_RAP/Relèves_Estimés_OMEGA / Default |
| `REF_ENTREP_DE_POSE` | 21, 30 | zones : POC_PERF: SuiviDep_C/Incidents_RAP/Relèves_Estimés_OMEGA / Default |
| `TABLE_REF_CODE_INSEE_AI` | 22, 42 |  |
| `TABLE_REF_COMMUNE_REGION` | 23, 41 |  |
| `LISTE_PCE_VIGIE_RAP_222` | 27, 40 |  |
| `AOPQUM_POC_SUIVI_ITV` | 44, 45, 54, 152, 153 | fréquences différentes : Hebdomadaire / Quotidien / Quotiedienne |
| `MATDEF_ARMATIS` | 52, 53 |  |
| `CHGT_CPT_AJOUT_MANUEL1` | 63, 66, 77, 81 |  |
| `CHGT_CPT_RETRAIT_MANUEL1` | 64, 67, 76, 80 |  |
| `H8_ETUDE` | 65, 68, 69, 75, 79 |  |
| `COMPTAGE_V12_GMAO` | 78, 82 |  |
| `MATDEF_MODIFICATION_MANUEL` | 141, 149, 151 | fréquences différentes : Ponctuel sur demande région (1 fois par  / Ponctuelle / Ponctuelle sur demande région (1 fois pa |
| `STATUT_COMMUNES` | 156, 159 | zones : POC_PERF: SuiviDep_C/Incidents_RAP/Relèves_Estimés_OMEGA / Default |

## 5. Sans table sur ED_UPLOADS : pas de règle (28 datasets, 33 lignes)

Une table existe ailleurs dans C3 pour 6 d'entre eux. Il faut décider s'ils passent dans ED_UPLOADS (la procédure créerait la table au premier chargement) :

- `NATOP_OPTIC` (ligne 34) : Autre schéma C3 seulement : à vérifier : BSPOC_DBT.BSPOC_NATOP_OPTIC_P (196)
- `PHOTO_SID_INT` (ligne 35) : Autre schéma C3 seulement : à vérifier : BSPOC_DBT.STG_PHOTO_SID_INT_P (49450181)
- `PHOTO_SID_CQ` (ligne 36) : BS_POC_M seulement : BSPOC_PHOTO_SID_CQ_P
- `PHOTO_SID_AUDIT` (ligne 37) : Autre schéma C3 seulement : à vérifier : BSPOC_DBT.BSPOC_PHOTO_SID_AUDIT_P (147)
- `REF_EXPORT_SITES_ATVC` (ligne 74) : BS_POC_M seulement : EXPORT_SITES_ATVC / REF_EXPORT_SITES_ATVC
- `SQS_FICHIER_DTS_DEPOSE` (ligne 88) : BS_POC_M seulement : SEED_SQS_FICHIER_DTS_DEPOSE

Aucune table dans C3 : `concatenation_09_07_25`, `TABLE_ARBRE_CAUSES`, `NAT_LIST_BLOQUE_VSIC`, `Liste_JIRA_SAT_ouvertes`, `NAT_RLV_OCT_REFUS`, `src_referentiel_armatis`, `FICHIER_NON_PUB_SAT`, `HGU_IGOR`, `AGORRA_2025_2024_2023`, `Prix`, `SOURCE_BAS_WB5224_PCE_ENGIE`, `Departement`, `241212_Export_exclusion`, `PRESTATION_COMPLEMENTAIRE`, `QUM`, `TICC_QUOT_COUPURE`, `SUP_QRF_SEUIL_CTRL_FICHIER`, `APF_retour_emetteur`, `Liste_emetteurs`, `Regle_de_categorisation`, `export_dossiers_OREC`, `PDD_2023_LE_110725_EXTRACTION_PDD_2023`.

## 6. Datasets absents de Dataiku : pas de règle (35 datasets, 41 lignes)

Ils ont été supprimés de Dataiku et n'ont pas de table ED_UPLOADS indiquée. Une seule exception à regarder : `REF_GAD_EM_PM` (ligne 117), où le fichier note une correspondance approximative dans ED_UPLOADS.

`CHGT_CPT_INSEE_FICHIER`, `Categories_INC_1`, `libelle_etatraitement_demande`, `DOUBLE_CHRONIQUE_EMETTEUR`, `Exclusion_plateau_acheminnement`, `NOPUB_GAZPARAID_XLSX`, `NP_defaillance_presta`, `CTRL_MEG_6PCE`, `Data_PCE`, `EXPORT_CRM_CONTRACTUALISATION`, `Extract_SofitAccount_EP`, `Referentiel_CAD_FRN`, `REF_CC_MEG`, `REF_CNT`, `REF_CNT_MEG`, `REF_COMPTES_MEG_DESAC`, `REF_CONTRACTUALISATION_ADICT`, `REF_DataSet_Contractualisation`, `REF_EXPORT_GAD`, `REF_GAD_EM_PM`, `REF_HISTO_M_GDA`, `REF_ID_API_31072024`, `REF_LIST_SIREN_ADICT`, `REF_OKTA_ADICT`, `REF_SERVICES_FRN_PONCTUEL`, `REF_SITES_ATVC`, `REF_TIERS`, `MATDEF_DATE_RETOUR_SET`, `MATDEF_CODE_FAB_COMPTEUR`, `DDEC_EMETTEUR_PROV1`, `CHGT_CPT_FICHIER_DATE`, `Export_Flyer_Ancien`, `Export_Flyer`, `POC_SAT_TLRV_PERIM_2022`, `SATURATION_SEMAINE_OPTIM`.
