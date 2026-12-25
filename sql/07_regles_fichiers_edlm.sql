-- =====================================================================
-- 07 - Règles META_CHARGEMENT_FICHIER des fichiers sources EDLM
--
-- Source : Fichiers_Sources_EDLM_20261224_rapprochement.xlsx (rapprochement du 24/12/2026),
-- une règle par table ED_UPLOADS de C3 (55 tables, 89 lignes du fichier source dont des doublons).
-- Les lignes sans table (« Pas de table sur ED_UPLOADS ») et les datasets supprimés de Dataiku n'ont
-- pas de règle : voir docs/REGLES_EDLM_A_VALIDER.md.
--
-- Rien n'est déduit en dehors du fichier source. Les points à confirmer sont marqués TODO :
--   - le stage et le sous-dossier où arrivent les fichiers (absents du fichier source) ;
--   - le séparateur des CSV (inconnu : ; par défaut) ; les XLSX n'en ont pas besoin ;
--   - le mode : OVERWRITE quand la table a autant de lignes que le dernier fichier (écart 0) ou moins
--     (dernier fichier pas encore chargé) ; TODO sinon ;
--   - les motifs généralisés sur la date à partir d'un seul nom connu.
-- LIGNE_ENTETE = 1 partout (en-tête en première ligne, valeur par défaut) : aucune autre information.
-- Les datasets « Plus utile, supprimé » qui ont encore une table ont leur règle avec ACTIF = FALSE.
--
-- Rejouable : les règles de ce script (COMMENTAIRE commençant par 'EDLM ') sont supprimées puis recréées.
-- =====================================================================
USE DATABASE BD_LEGACY_SDD_C3;
USE SCHEMA ED_UPLOADS;

-- >>> TODO : stage où arrivent les fichiers EDLM (nom complet, sans @)
SET STAGE_EDLM   = 'BD_LEGACY_SDD_C3.ED_UPLOADS.TODO_NOM_DU_STAGE';
-- >>> TODO : sous-dossier du stage, avec / final (ex. 'edlm/'), ou '' si les fichiers sont à la racine
SET DOSSIER_EDLM = '';

DELETE FROM ED_UPLOADS.META_CHARGEMENT_FICHIER WHERE STARTSWITH(COMMENTAIRE, 'EDLM ');

INSERT INTO ED_UPLOADS.META_CHARGEMENT_FICHIER
    (NOM_STAGE, PATTERN_FICHIER, TABLE_CIBLE, SEPARATEUR, LIGNE_ENTETE, MODE_CHARGEMENT, FEUILLE_XLSX, ACTIF, COMMENTAIRE)
-- REF_FOURNISSEUR | D2E POST ADEC | A chaque ajout d'un fournisseur ou changement des informations liées à un fournisseur | lignes source 2
--   fichiers connus : Pilotage_Suivi_Contractualisation_V1(REFERENTIEL_FOURNISSEUR) (2).csv
--   TODO séparateur CSV inconnu : ; par défaut, à vérifier sur un fichier
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'Pilotage_Suivi_Contractualisation_V1[(]REFERENTIEL_FOURNISSEUR[)] [(]2[)][.]csv', 'ED_UPLOADS.REF_FOURNISSEUR', ';', 1, 'OVERWRITE', NULL, TRUE, 'EDLM REF_FOURNISSEUR - D2E POST ADEC - A chaque ajout d''un fournisseur ou changement des informations liées à un fournisseur'
UNION ALL
-- REF_EM_PM_SIREN_SIRET | D2E POST ADEC | A chaque changement de SIREN / SIRET | lignes source 3
--   fichiers connus : EM_PM_SIREN_SIRET.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'EM_PM_SIREN_SIRET[.]xlsx', 'ED_UPLOADS.REF_EM_PM_SIREN_SIRET', NULL, 1, 'OVERWRITE', 'Sheet1', TRUE, 'EDLM REF_EM_PM_SIREN_SIRET - D2E POST ADEC - A chaque changement de SIREN / SIRET'
UNION ALL
-- REF_REFERENTIEL_COLLECTIVITE | D2E POST ADEC | A chaque changement des collectivités | lignes source 4
--   fichiers connus : référentiel-collectivités.csv
--   TODO séparateur CSV inconnu : ; par défaut, à vérifier sur un fichier
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'référentiel-collectivités[.]csv', 'ED_UPLOADS.REF_REFERENTIEL_COLLECTIVITE', ';', 1, 'OVERWRITE', NULL, TRUE, 'EDLM REF_REFERENTIEL_COLLECTIVITE - D2E POST ADEC - A chaque changement des collectivités'
UNION ALL
-- PLANIFICATION_JOB_AMELIORATION | Optimisation du parc d'émetteurs | A la demande (rarement) | lignes source 5
--   fichiers connus : Planification_Job_v4_par_region.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'Planification_Job_v4_par_region[.]xlsx', 'ED_UPLOADS.PLANIFICATION_JOB_AMELIORATION', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM Planification_Job_Amelioration - Optimisation du parc d''émetteurs - A la demande (rarement)'
UNION ALL
-- MATDEF_SEUIL_INDICA_1 | SUVI MATDEF | Annuelle | lignes source 6, 7
--   fichiers connus : Indicateur MATDEF Principal Seuil 2026.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'Indicateur MATDEF Principal Seuil 2026[.]xlsx', 'ED_UPLOADS.MATDEF_SEUIL_INDICA_1', NULL, 1, 'OVERWRITE', 'Sheet1', TRUE, 'EDLM MATDEF_SEUIL_INDICA_1 - SUVI MATDEF - Annuelle'
UNION ALL
-- TABLE_ANNEE_MOIS_REF | DECORTIK ACH 228 | Chargé une seule fois, fichier mort | lignes source 10
--   fichiers connus : TABLE_ANNEE_MOIS_REF.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'TABLE_ANNEE_MOIS_REF[.]xlsx', 'ED_UPLOADS.TABLE_ANNEE_MOIS_REF', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM TABLE_ANNEE_MOIS_REF - DECORTIK ACH 228 - Chargé une seule fois, fichier mort'
UNION ALL
-- TABLE_REGION_REF | DECORTIK ACH 228 | Chargé une seule fois, fichier mort | lignes source 11
--   fichiers connus : TABLE_REF_REGION_20220415.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'TABLE_REF_REGION_20220415[.]xlsx', 'ED_UPLOADS.TABLE_REGION_REF', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM TABLE_REGION_REF - DECORTIK ACH 228 - Chargé une seule fois, fichier mort'
UNION ALL
-- TABLE_REF_FABRICANT | DECORTIK ACH 228 | Chargé une seule fois, fichier mort | lignes source 12
--   fichiers connus : TABLE_REF_FABRICANT_20220426.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'TABLE_REF_FABRICANT_20220426[.]xlsx', 'ED_UPLOADS.TABLE_REF_FABRICANT', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM TABLE_REF_FABRICANT - DECORTIK ACH 228 - Chargé une seule fois, fichier mort'
UNION ALL
-- TABLE_REF_TYPE_EMETTEUR | DECORTIK ACH 228 | Chargé une seule fois, fichier mort | lignes source 13
--   fichiers connus : TABLE_REF_TYPE_EMETTEUR_20220530.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'TABLE_REF_TYPE_EMETTEUR_20220530[.]xlsx', 'ED_UPLOADS.TABLE_REF_TYPE_EMETTEUR', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM TABLE_REF_TYPE_EMETTEUR - DECORTIK ACH 228 - Chargé une seule fois, fichier mort'
UNION ALL
-- STOCK_MATDEF | SUVI_MATDEF ; SUVI MATDEF | Chargé une seule fois, fichier mort | lignes source 14, 26, 33
--   fichiers connus : STOCK_MATDEF.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'STOCK_MATDEF[.]xlsx', 'ED_UPLOADS.STOCK_MATDEF', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM STOCK_MATDEF - SUVI_MATDEF / SUVI MATDEF - Chargé une seule fois, fichier mort'
UNION ALL
-- AOPQUM_POC_CALIBRE | AOP_QUM | Chargé une seule fois, fichier mort | lignes source 15, 18, 29
--   fichiers connus : Compteur_type.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'Compteur_type[.]xlsx', 'ED_UPLOADS.AOPQUM_POC_CALIBRE', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM AOPQUM_POC_CALIBRE - AOP_QUM - Chargé une seule fois, fichier mort'
UNION ALL
-- AOPQUM_POC_CFAB | AOP_QUM | Chargé une seule fois, fichier mort | lignes source 16, 19, 28
--   fichiers connus : AOPQUM_POC_CFAB.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'AOPQUM_POC_CFAB[.]xlsx', 'ED_UPLOADS.AOPQUM_POC_CFAB', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM AOPQUM_POC_CFAB - AOP_QUM - Chargé une seule fois, fichier mort'
UNION ALL
-- ZOOM_PB_OMNI_V3 | Zoom Estimations 3 mois et + | Chargé une seule fois, fichier mort | lignes source 17, 24, 25, 32
--   fichiers connus : ZOOM_PB_OMNI_V3.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'ZOOM_PB_OMNI_V3[.]xlsx', 'ED_UPLOADS.ZOOM_PB_OMNI_V3', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM ZOOM_PB_OMNI_V3 - Zoom Estimations 3 mois et + - Chargé une seule fois, fichier mort'
UNION ALL
-- ARRETESICOLOCCOMMUNES_CRAC | POC_PERF: SuiviDep_C/Incidents_RAP/Relèves_Estimés_OMEGA ; Default | Chargé une seule fois, fichier mort | lignes source 20, 31
--   fichiers connus : ArrÃªtÃ© SiColoc des communes CRAC.xlsx
--   TODO nom mal encodé dans le fichier source (ArrÃªtÃ©) : le motif accepte les deux écritures
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'Arr(ê|Ãª)t(é|Ã©) SiColoc des communes CRAC[.]xlsx', 'ED_UPLOADS.ARRETESICOLOCCOMMUNES_CRAC', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM ArreteSiColocCommunes_CRAC - POC_PERF: SuiviDep_C/Incidents_RAP/Relèves_Estimés_OMEGA / Default - Chargé une seule fois, fichier mort'
UNION ALL
-- REF_ENTREP_DE_POSE | POC_PERF: SuiviDep_C/Incidents_RAP/Relèves_Estimés_OMEGA ; Default | Chargé une seule fois, fichier mort | lignes source 21, 30
--   fichiers connus : Entreprises de pose.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'Entreprises de pose[.]xlsx', 'ED_UPLOADS.REF_ENTREP_DE_POSE', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM Ref_Entrep_de_pose - POC_PERF: SuiviDep_C/Incidents_RAP/Relèves_Estimés_OMEGA / Default - Chargé une seule fois, fichier mort'
UNION ALL
-- TABLE_REF_CODE_INSEE_AI | DECORTIK ACH 228 | Chargé une seule fois, fichier mort | lignes source 22, 42
--   fichiers connus : TABLE_REF_CODE_INSEE_AI_20230503.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'TABLE_REF_CODE_INSEE_AI_20230503[.]xlsx', 'ED_UPLOADS.TABLE_REF_CODE_INSEE_AI', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM TABLE_REF_CODE_INSEE_AI - DECORTIK ACH 228 - Chargé une seule fois, fichier mort'
UNION ALL
-- TABLE_REF_COMMUNE_REGION | Tableau de bord des causes d'estimations | Chargé une seule fois, fichier mort | lignes source 23, 41
--   fichiers connus : TABLE_REF_COMMUNE_REGION_20210728.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'TABLE_REF_COMMUNE_REGION_20210728[.]xlsx', 'ED_UPLOADS.TABLE_REF_COMMUNE_REGION', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM TABLE_REF_COMMUNE_REGION - Tableau de bord des causes d''estimations - Chargé une seule fois, fichier mort'
UNION ALL
-- LISTE_PCE_VIGIE_RAP_222 | GDD_GI | Chargé une seule fois, fichier mort | lignes source 27, 40
--   fichiers connus : LISTE PCE VIGIE RAP 222.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'LISTE PCE VIGIE RAP 222[.]xlsx', 'ED_UPLOADS.LISTE_PCE_VIGIE_RAP_222', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM LISTE_PCE_VIGIE_RAP_222 - GDD_GI - Chargé une seule fois, fichier mort'
UNION ALL
-- CRAC_TRANSCO_GEN | Default | Chargé une seule fois, fichier mort | lignes source 38
--   fichiers connus : CRAC Transco Gen.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'CRAC Transco Gen[.]xlsx', 'ED_UPLOADS.CRAC_TRANSCO_GEN', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM CRAC_Transco_Gen - Default - Chargé une seule fois, fichier mort'
UNION ALL
-- AOPQUM_POC_SUIVI_ITV | AOP_QUM | Hebdomadaire ; Quotidien ; Quotiedienne | lignes source 44, 45, 54, 152, 153
--   fichiers connus : suivi_interventions_view-2026-12-24.xlsx ; suivi_interventions_view-2026-10-28.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'suivi_interventions_view-[0-9]{4}-[0-9]{2}-[0-9]{2}[.]xlsx', 'ED_UPLOADS.AOPQUM_POC_SUIVI_ITV', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM AOPQUM_POC_SUIVI_ITV - AOP_QUM - Hebdomadaire / Quotidien / Quotiedienne'
UNION ALL
-- REF_ACCREDITATION_DET | D2E POST ADEC | Hebdomadaire | lignes source 46
--   fichiers connus : sofit_accreditation_export_DETENTEUR_CONTRAT_FOURNITURE_20260908-013715.csv
--   TODO motif généralisé sur la date à partir d'un seul nom connu : à confirmer
--   TODO séparateur CSV inconnu : ; par défaut, à vérifier sur un fichier
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'sofit_accreditation_export_DETENTEUR_CONTRAT_FOURNITURE_[0-9]{8}-[0-9]{6}[.]csv', 'ED_UPLOADS.REF_ACCREDITATION_DET', ';', 1, 'OVERWRITE', NULL, TRUE, 'EDLM REF_ACCREDITATION_DET - D2E POST ADEC - Hebdomadaire'
UNION ALL
-- REF_CONTRAT_ADICT | D2E POST ADEC | Hebdomadaire | lignes source 47
--   fichiers connus : acr-accreditations-2026-09-09-CONTRAT.csv
--   TODO motif généralisé sur la date à partir d'un seul nom connu : à confirmer
--   TODO séparateur CSV inconnu : ; par défaut, à vérifier sur un fichier
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'acr-accreditations-[0-9]{4}-[0-9]{2}-[0-9]{2}-CONTRAT[.]csv', 'ED_UPLOADS.REF_CONTRAT_ADICT', ';', 1, 'OVERWRITE', NULL, TRUE, 'EDLM REF_CONTRAT_ADICT - D2E POST ADEC - Hebdomadaire'
UNION ALL
-- REF_EXPORT_CNT | D2E POST ADEC | Hebdomadaire | lignes source 48
--   fichiers connus : cnt_reporting_2026-09-09.csv
--   TODO motif généralisé sur la date à partir d'un seul nom connu : à confirmer
--   TODO séparateur CSV inconnu : ; par défaut, à vérifier sur un fichier
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'cnt_reporting_[0-9]{4}-[0-9]{2}-[0-9]{2}[.]csv', 'ED_UPLOADS.REF_EXPORT_CNT', ';', 1, 'OVERWRITE', NULL, TRUE, 'EDLM REF_EXPORT_CNT - D2E POST ADEC - Hebdomadaire'
UNION ALL
-- REF_GAD | D2E POST ADEC | Hebdomadaire | lignes source 49
--   fichiers connus : export_GAD_20260909_094525.csv ; export_GAD_20260922_171717.csv
--   TODO séparateur CSV inconnu : ; par défaut, à vérifier sur un fichier
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'export_GAD_[0-9]{8}_[0-9]{6}[.]csv', 'ED_UPLOADS.REF_GAD', ';', 1, 'OVERWRITE', NULL, TRUE, 'EDLM REF_GAD - D2E POST ADEC - Hebdomadaire'
UNION ALL
-- REF_GDA_ADMIN_ADICT | D2E POST ADEC | Hebdomadaire | lignes source 50
--   fichiers connus : acr-accreditations-2026-09-09-ADMIN.csv
--   TODO motif généralisé sur la date à partir d'un seul nom connu : à confirmer
--   TODO séparateur CSV inconnu : ; par défaut, à vérifier sur un fichier
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'acr-accreditations-[0-9]{4}-[0-9]{2}-[0-9]{2}-ADMIN[.]csv', 'ED_UPLOADS.REF_GDA_ADMIN_ADICT', ';', 1, 'OVERWRITE', NULL, TRUE, 'EDLM REF_GDA_ADMIN_ADICT - D2E POST ADEC - Hebdomadaire'
UNION ALL
-- REF_USER_API | D2E POST ADEC | Hebdomadaire | lignes source 51
--   fichiers connus : OKTA_ADICT_09092026.xlsx
--   TODO motif généralisé sur la date à partir d'un seul nom connu : à confirmer
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'OKTA_ADICT_[0-9]{8}[.]xlsx', 'ED_UPLOADS.REF_USER_API', NULL, 1, 'OVERWRITE', 'Feuil1', TRUE, 'EDLM REF_USER_API - D2E POST ADEC - Hebdomadaire'
UNION ALL
-- MATDEF_ARMATIS | SUVI MATDEF | Hebdomadaire | lignes source 52, 53
--   fichiers connus : GRDF_ACT2_MATDEF_IDF_20261019.xlsx ; GRDF_ACT2_MATDEF_IDF_20261211.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'GRDF_ACT2_MATDEF_IDF_[0-9]{8}[.]xlsx', 'ED_UPLOADS.MATDEF_ARMATIS', NULL, 1, 'OVERWRITE', 'Sheet1', TRUE, 'EDLM MATDEF_ARMATIS - SUVI MATDEF - Hebdomadaire'
UNION ALL
-- AOPQUM_POC_ARDG | AOP_QUM | Hebdomadaire | lignes source 55
--   fichiers connus : region_ardg.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'region_ardg[.]xlsx', 'ED_UPLOADS.AOPQUM_POC_ARDG', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM AOPQUM_POC_ARDG - AOP_QUM - Hebdomadaire'
UNION ALL
-- POC_POINT_INSPECTNEWREF | POC_SATURATION | Mensuel (à la demande) | lignes source 57
--   fichiers connus : PointInspect_Juin2026.csv
--   TODO nom avec le mois (Juin2026) : motif exact, à généraliser si le nom change chaque mois
--   TODO séparateur CSV inconnu : ; par défaut, à vérifier sur un fichier
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'PointInspect_Juin2026[.]csv', 'ED_UPLOADS.POC_POINT_INSPECTNEWREF', ';', 1, 'OVERWRITE', NULL, TRUE, 'EDLM POC_POINT_INSPECTNEWREF - POC_SATURATION - Mensuel (à la demande)'
UNION ALL
-- KATI_EXPORT_INCIDENT | DECORTIK ACH 228 | Mensuelle | lignes source 59
--   fichiers connus : KATI_EXPORT_Incident_202609.csv ; KATI_EXPORT_Incident_202611.csv
--   TODO séparateur CSV inconnu : ; par défaut, à vérifier sur un fichier
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'KATI_EXPORT_Incident_[0-9]{6}[.]csv', 'ED_UPLOADS.KATI_EXPORT_INCIDENT', ';', 1, 'OVERWRITE', NULL, TRUE, 'EDLM KATI_EXPORT_INCIDENT - DECORTIK ACH 228 - Mensuelle'
UNION ALL
-- EXPORT_KSPER_FILTRE | DECORTIK ACH 228 | Mensuelle | lignes source 60
--   fichiers connus : EXPORT_KSPER_FILTRE_202609.xlsx ; EXPORT_KSPER_FILTRE_202611.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'EXPORT_KSPER_FILTRE_[0-9]{6}[.]xlsx', 'ED_UPLOADS.EXPORT_KSPER_FILTRE', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM EXPORT_KSPER_FILTRE - DECORTIK ACH 228 - Mensuelle'
UNION ALL
-- EXPORT_UC_FILTRE_PRIORITE | DECORTIK ACH 228 | Mensuelle | lignes source 61
--   fichiers connus : EXPORT_CONCENTRATEUR_PRIORITE_202609.xlsx ; EXPORT_CONCENTRATEUR_PRIORITE_202611.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'EXPORT_CONCENTRATEUR_PRIORITE_[0-9]{6}[.]xlsx', 'ED_UPLOADS.EXPORT_UC_FILTRE_PRIORITE', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM EXPORT_UC_FILTRE_PRIORITE - DECORTIK ACH 228 - Mensuelle'
UNION ALL
-- CHGT_CPT_AJOUT_MANUEL1 | DDEC_CHANGEMENT_COMPTEUR | Mensuelle | lignes source 63, 66, 77, 81
--   fichiers connus : 2610 Ajout manuel matdef.xlsx ; 2026-11_Ajout liste manuelle  ADES AOP Analyse Franck ITG SE IDF.xlsx
--   TODO noms différents à chaque envoi : motif = noms connus seulement, à remplacer par une convention de nommage
SELECT $STAGE_EDLM, $DOSSIER_EDLM || '(2610 Ajout manuel matdef[.]xlsx|2026-11_Ajout liste manuelle  ADES AOP Analyse Franck ITG SE IDF[.]xlsx)', 'ED_UPLOADS.CHGT_CPT_AJOUT_MANUEL1', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM CHGT_CPT_AJOUT_MANUEL1 - DDEC_CHANGEMENT_COMPTEUR - Mensuelle'
UNION ALL
-- CHGT_CPT_RETRAIT_MANUEL1 | DDEC_CHANGEMENT_COMPTEUR | Mensuelle | lignes source 64, 67, 76, 80
--   fichiers connus : 2610 Matdef retrait.xlsx ; MATDEF 2611 a retirer.xlsx
--   TODO noms différents à chaque envoi : motif = noms connus seulement, à remplacer par une convention de nommage
SELECT $STAGE_EDLM, $DOSSIER_EDLM || '(2610 Matdef retrait[.]xlsx|MATDEF 2611 a retirer[.]xlsx)', 'ED_UPLOADS.CHGT_CPT_RETRAIT_MANUEL1', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM CHGT_CPT_RETRAIT_MANUEL1 - DDEC_CHANGEMENT_COMPTEUR - Mensuelle'
UNION ALL
-- H8_ETUDE | ECCAU AUDEREC H8 | Mensuelle | lignes source 65, 68, 69, 75, 79
--   fichiers connus : Liste H8.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'Liste H8[.]xlsx', 'ED_UPLOADS.H8_ETUDE', NULL, 1, 'OVERWRITE', 'Feuil1', TRUE, 'EDLM H8_ETUDE - ECCAU AUDEREC H8 - Mensuelle'
UNION ALL
-- EXPORT_SITES_ATVC | D2E_Traitements | Mensuelle | lignes source 70
--   fichiers connus : atoutvisuconso_export_sites_20260902.csv ; atoutvisuconso_export_sites_20261221.csv
--   TODO séparateur CSV inconnu : ; par défaut, à vérifier sur un fichier
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'atoutvisuconso_export_sites_[0-9]{8}[.]csv', 'ED_UPLOADS.EXPORT_SITES_ATVC', ';', 1, 'OVERWRITE', NULL, TRUE, 'EDLM EXPORT_SITES_ATVC - D2E_Traitements - Mensuelle'
UNION ALL
-- MADABO | D2E_Traitements | Mensuelle | lignes source 71
--   fichiers connus : MADABO-20260831.csv ; MADABO-20261130.csv
--   TODO séparateur CSV inconnu : ; par défaut, à vérifier sur un fichier
--   TODO mode à confirmer : écart table - fichier = 21357 (table plus grande que le dernier fichier : APPEND possible)
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'MADABO-[0-9]{8}[.]csv', 'ED_UPLOADS.MADABO', ';', 1, 'OVERWRITE', NULL, TRUE, 'EDLM MADABO - D2E_Traitements - Mensuelle'
UNION ALL
-- REF_CLIENT_ATVC | D2E_Traitements | Mensuelle | lignes source 72
--   fichiers connus : atoutvisuconso_export_clients_20260902.csv ; atoutvisuconso_export_clients_20261221.csv
--   TODO séparateur CSV inconnu : ; par défaut, à vérifier sur un fichier
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'atoutvisuconso_export_clients_[0-9]{8}[.]csv', 'ED_UPLOADS.REF_CLIENT_ATVC', ';', 1, 'OVERWRITE', NULL, TRUE, 'EDLM REF_CLIENT_ATVC - D2E_Traitements - Mensuelle'
UNION ALL
-- REF_DEMANDES_ATVC_F | D2E_Traitements | Mensuelle | lignes source 73
--   fichiers connus : Export ATVC 01.09.2026.xlsx ; Export ATVC 01.12.2026.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'Export ATVC [0-9]{2}[.][0-9]{2}[.][0-9]{4}[.]xlsx', 'ED_UPLOADS.REF_DEMANDES_ATVC_F', NULL, 1, 'OVERWRITE', 'Demandes Atoutvisu', TRUE, 'EDLM REF_DEMANDES_ATVC_F - D2E_Traitements - Mensuelle'
UNION ALL
-- COMPTAGE_V12_GMAO | GDD_GI | Mensuelle | lignes source 78, 82
--   fichiers connus : Comptage_v1.2_20240810.csv ; Rapport 1.csv
--   TODO deux fichiers de deux projets (BSHG : Comptage_v1.2_..., PAP : Rapport 1.csv) vers la même table : à confirmer, en OVERWRITE le dernier arrivé remplace l'autre
--   TODO séparateur CSV inconnu : ; par défaut, à vérifier sur un fichier
--   TODO mode à confirmer : pas de comptage dans le fichier source
SELECT $STAGE_EDLM, $DOSSIER_EDLM || '(Comptage_v1[.]2_20240810[.]csv|Rapport 1[.]csv)', 'ED_UPLOADS.COMPTAGE_V12_GMAO', ';', 1, 'OVERWRITE', NULL, TRUE, 'EDLM Comptage_v12_GMAO - GDD_GI - Mensuelle'
UNION ALL
-- AOPQUM_DDEC_LISTE_PRIO_INJECTION | AOP_QUM | Plus utile, supprimé | lignes source 133
--   fichiers connus : fichier prioritaire ENI.xlsx
--   dataset « Plus utile, supprimé » : règle inactive
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'fichier prioritaire ENI[.]xlsx', 'ED_UPLOADS.AOPQUM_DDEC_LISTE_PRIO_INJECTION', NULL, 1, 'OVERWRITE', NULL, FALSE, 'EDLM AOPQUM_DDEC_LISTE_PRIO_INJECTION - AOP_QUM - Plus utile, supprimé'
UNION ALL
-- AOPQUM_POC_CHANTIER_RADIO | AOP_QUM | Plus utile, supprimé | lignes source 134
--   fichiers connus : Chantier RADIO SUPERR - SUP QM-20230616.xlsx
--   dataset « Plus utile, supprimé » : règle inactive
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'Chantier RADIO SUPERR - SUP QM-20230616[.]xlsx', 'ED_UPLOADS.AOPQUM_POC_CHANTIER_RADIO', NULL, 1, 'OVERWRITE', NULL, FALSE, 'EDLM AOPQUM_POC_CHANTIER_RADIO - AOP_QUM - Plus utile, supprimé'
UNION ALL
-- AOPQUM_DDEC_EQUIPE | AOP_QUM | Plus utile, supprimé | lignes source 135
--   fichiers connus : AOPQUM_DDEC_EQUIPE.xlsx
--   dataset « Plus utile, supprimé » : règle inactive
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'AOPQUM_DDEC_EQUIPE[.]xlsx', 'ED_UPLOADS.AOPQUM_DDEC_EQUIPE', NULL, 1, 'OVERWRITE', 'Feuil1', FALSE, 'EDLM AOPQUM_DDEC_EQUIPE - AOP_QUM - Plus utile, supprimé'
UNION ALL
-- AOPQUM_POC_PER2022_OLD | AOP_QUM | Plus utile, supprimé | lignes source 136
--   fichiers connus : AOPQUM_POC_PER20230605.xlsx
--   dataset « Plus utile, supprimé » : règle inactive
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'AOPQUM_POC_PER20230605[.]xlsx', 'ED_UPLOADS.AOPQUM_POC_PER2022_OLD', NULL, 1, 'OVERWRITE', NULL, FALSE, 'EDLM AOPQUM_POC_PER2022_OLD - AOP_QUM - Plus utile, supprimé'
UNION ALL
-- AOPQUM_DDEC_CN_ZONE_PROFIL | AOP_QUM | Plus utile, supprimé | lignes source 137
--   fichiers connus : CMCONULLRE.xlsx
--   dataset « Plus utile, supprimé » : règle inactive
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'CMCONULLRE[.]xlsx', 'ED_UPLOADS.AOPQUM_DDEC_CN_ZONE_PROFIL', NULL, 1, 'OVERWRITE', 'CMCONULLRE', FALSE, 'EDLM AOPQUM_DDEC_CN_ZONE_PROFIL - AOP_QUM - Plus utile, supprimé'
UNION ALL
-- MATDEF_MODIFICATION_MANUEL | SUVI MATDEF | Ponctuel sur demande région (1 fois par mois à 1 fois par trimestre) ; Ponctuelle ; Ponctuelle sur demande région (1 foi | lignes source 141, 149, 151
--   fichiers connus : MATDEF_MODIFICATION_MANUEL.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'MATDEF_MODIFICATION_MANUEL[.]xlsx', 'ED_UPLOADS.MATDEF_MODIFICATION_MANUEL', NULL, 1, 'OVERWRITE', 'Feuil1', TRUE, 'EDLM MATDEF_MODIFICATION_MANUEL - SUVI MATDEF - Ponctuel sur demande région (1 fois par mois à 1 fois par trimestre) / Ponctuelle / Ponctuelle sur demande région (1 fois par mois à 1 fois par trimestre)'
UNION ALL
-- SQS_SEUIL_CONTROLE_FICHIER | SUPQUM_SIRSE | Ponctuelle | lignes source 142
--   fichiers connus : Seuils TDB SIRSE.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'Seuils TDB SIRSE[.]xlsx', 'ED_UPLOADS.SQS_SEUIL_CONTROLE_FICHIER', NULL, 1, 'OVERWRITE', 'Feuil1', TRUE, 'EDLM SQS_SEUIL_CONTROLE_FICHIER - SUPQUM_SIRSE - Ponctuelle'
UNION ALL
-- PMOD_SEUIL_CONTROLE_FICHIER | Optimisation du parc d'émetteurs | Ponctuelle | lignes source 143
--   fichiers connus : Seuils TDB SIAS.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'Seuils TDB SIAS[.]xlsx', 'ED_UPLOADS.PMOD_SEUIL_CONTROLE_FICHIER', NULL, 1, 'OVERWRITE', 'Feuil1', TRUE, 'EDLM PMOD_SEUIL_CONTROLE_FICHIER - Optimisation du parc d''émetteurs - Ponctuelle'
UNION ALL
-- ANALYSE_DEPOSE_FICHIER_APF | DDEC_SUP_QUM | Ponctuelle | lignes source 145
--   fichiers connus : Compteur emetteur APF.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'Compteur emetteur APF[.]xlsx', 'ED_UPLOADS.ANALYSE_DEPOSE_FICHIER_APF', NULL, 1, 'OVERWRITE', 'Feuil1', TRUE, 'EDLM ANALYSE_DEPOSE_FICHIER_APF - DDEC_SUP_QUM - Ponctuelle'
UNION ALL
-- ANALYSE_DEPOSE_FAMILLE_FINALE | DDEC_SUP_QUM | Ponctuelle | lignes source 146
--   fichiers connus : Famille finale v2.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'Famille finale v2[.]xlsx', 'ED_UPLOADS.ANALYSE_DEPOSE_FAMILLE_FINALE', NULL, 1, 'OVERWRITE', 'Feuil1', TRUE, 'EDLM ANALYSE_DEPOSE_FAMILLE_FINALE - DDEC_SUP_QUM - Ponctuelle'
UNION ALL
-- AOPQUM_DDEC_LISTE_ENV_PRESTA | AOP_QUM | Ponctuelle (A la demande) | lignes source 150
--   fichiers connus : Liste traitement transmises - Full (5).xlsx ; Liste traitement transmises - Full (1) 1.xlsx
--   TODO deux noms connus (Full (5) / Full (1) 1) : motif = noms connus seulement, à généraliser
SELECT $STAGE_EDLM, $DOSSIER_EDLM || '(Liste traitement transmises - Full [(]5[)][.]xlsx|Liste traitement transmises - Full [(]1[)] 1[.]xlsx)', 'ED_UPLOADS.AOPQUM_DDEC_LISTE_ENV_PRESTA', NULL, 1, 'OVERWRITE', 'Feuil1', TRUE, 'EDLM AOPQUM_DDEC_LISTE_ENV_PRESTA - AOP_QUM - Ponctuelle (A la demande)'
UNION ALL
-- STATUT_COMMUNES | POC_PERF: SuiviDep_C/Incidents_RAP/Relèves_Estimés_OMEGA ; Default | Rarement (à la demande) | lignes source 156, 159
--   fichiers connus : 01082023-TABLE STATUT COMMUNES-NAT-v1.csv
--   TODO séparateur CSV inconnu : ; par défaut, à vérifier sur un fichier
SELECT $STAGE_EDLM, $DOSSIER_EDLM || '01082023-TABLE STATUT COMMUNES-NAT-v1[.]csv', 'ED_UPLOADS.STATUT_COMMUNES', ';', 1, 'OVERWRITE', NULL, TRUE, 'EDLM STATUT_COMMUNES - POC_PERF: SuiviDep_C/Incidents_RAP/Relèves_Estimés_OMEGA / Default - Rarement (à la demande)'
UNION ALL
-- POC_SIPR_DEP | POC_SATURATION | Rarement (à la demande) | lignes source 160
--   fichiers connus : sipr-depl-20240202-0958.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'sipr-depl-20240202-0958[.]xlsx', 'ED_UPLOADS.POC_SIPR_DEP', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM POC_SIPR_DEP - POC_SATURATION - Rarement (à la demande)'
UNION ALL
-- POC_LISTE_DE_COMMUNE_SIPR_NEW_REF | POC_SATURATION | Rarement (à la demande) | lignes source 161
--   fichiers connus : Liste de commune SIPR New Ref.csv
--   TODO séparateur CSV inconnu : ; par défaut, à vérifier sur un fichier
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'Liste de commune SIPR New Ref[.]csv', 'ED_UPLOADS.POC_LISTE_DE_COMMUNE_SIPR_NEW_REF', ';', 1, 'OVERWRITE', NULL, TRUE, 'EDLM POC_Liste_de_commune_SIPR_New_Ref - POC_SATURATION - Rarement (à la demande)'
UNION ALL
-- POC_FICHIER_COMMUNES_OPTIM_DEPK | POC_SATURATION | Rarement (à la demande) | lignes source 162
--   fichiers connus : CommunesOPTIMISEESDEPK TERMINE_Total.xlsx
SELECT $STAGE_EDLM, $DOSSIER_EDLM || 'CommunesOPTIMISEESDEPK TERMINE_Total[.]xlsx', 'ED_UPLOADS.POC_FICHIER_COMMUNES_OPTIM_DEPK', NULL, 1, 'OVERWRITE', NULL, TRUE, 'EDLM POC_FICHIER_COMMUNES_OPTIM_DEPK - POC_SATURATION - Rarement (à la demande)'
;

-- Contrôle : règles créées, et motifs qui se recouvrent (doit être vide)
SELECT ID_REGLE, ACTIF, TABLE_CIBLE, PATTERN_FICHIER, SEPARATEUR, FEUILLE_XLSX, MODE_CHARGEMENT, COMMENTAIRE
  FROM ED_UPLOADS.META_CHARGEMENT_FICHIER
 WHERE STARTSWITH(COMMENTAIRE, 'EDLM ')
 ORDER BY TABLE_CIBLE;
