import json

import pendulum

from airflow.exceptions import AirflowFailException
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Param, task

from edlm_utils.utils.common_dag import common_dag
from edlm_utils.utils.dag_config import DagConfig
from edlm_utils.utils.envs import ENVS
from edlm_utils.utils.operators import ExecuteurProcedureSnowflake

FICHIERS_A_CHARGER = (
    "{% set demandes = (params.fichiers or '') | trim %}"
    "{% if demandes %}{{ demandes }}"
    "{% else %}{% set detection = ti.xcom_pull(task_ids='Detection_nouveaux_fichiers') %}"
    "{{ detection if detection is string else (detection | tojson) }}{% endif %}"
)


def _lire_json(valeur):
    if isinstance(valeur, str):
        return json.loads(valeur)
    return valeur or {}


def _archivage(cle):
    return "{{ ti.xcom_pull(task_ids='Fichiers_a_archiver')['" + cle + "'] }}"


for env in ENVS:
    cfg = DagConfig("var_dag_edlm_drc_chargement_fichiers", env=env)
    snowflake_params = cfg.snowflake_params()
    with common_dag(
        dag_id=f"DAG_SNO_LEGACY_EDLM_DRC_CHARGEMENT_FICHIERS_BIE_quotidien_{env.lower()}",
        start_date=pendulum.datetime(2026, 12, 28, tz="Europe/Paris"),
        catchup=False,
        tags=["LEGACY", "SNO", "EDLM", "DRC", "ED_UPLOADS", "FICHIERS", env.upper()],
        max_active_runs=1,
        default_args=cfg.default_args(),
        trigger_upstream_evt=False,
        config=cfg,
        params={
            "fichiers": Param("", type=["null", "string"],
                              description="Noms de fichiers séparés par des virgules (relatifs à la racine du stage). "
                                          "Vide = détection automatique des nouveaux fichiers"),
            "simulation": Param(False, type="boolean",
                                description="TRUE : contrôles complets, aucune table écrite, aucun fichier déplacé"),
            "forcer": Param(False, type="boolean",
                            description="TRUE : la détection garde tous les fichiers présents, même déjà chargés ou en erreur"),
        },
    ) as dag:
        start = EmptyOperator(task_id="Start")

        @task.branch(task_id="Choix_mode")
        def choix_mode(**context):
            demandes = (context["params"].get("fichiers") or "").strip()
            return "Lancement_direct" if demandes else "Detection_nouveaux_fichiers"

        Choix_mode = choix_mode()

        Detection_nouveaux_fichiers = ExecuteurProcedureSnowflake(
            task_id="Detection_nouveaux_fichiers",
            snowflake_procedure_name="SP_DETECTER_NOUVEAUX_FICHIERS",
            procedure_params=[
                cfg["stage"][env],
                "{{ 'true' if params.forcer else 'false' }}",
            ],
            **snowflake_params,
        )

        @task.short_circuit(task_id="Fichiers_a_traiter")
        def fichiers_a_traiter(ti=None):
            detection = _lire_json(ti.xcom_pull(task_ids="Detection_nouveaux_fichiers"))
            if detection.get("dry_run"):
                return True
            return bool(detection.get("nb_fichiers_a_charger") or detection.get("nb_fichiers_a_archiver"))

        Fichiers_a_traiter = fichiers_a_traiter()

        Lancement_direct = EmptyOperator(task_id="Lancement_direct")

        Chargement_fichiers = ExecuteurProcedureSnowflake(
            task_id="Chargement_fichiers",
            snowflake_procedure_name="SP_LANCER_CHARGEMENT",
            procedure_params=[
                cfg["stage"][env],
                FICHIERS_A_CHARGER,
                "{{ 'true' if params.simulation else 'false' }}",
                True,
            ],
            trigger_rule="none_failed_min_one_success",
            **snowflake_params,
        )

        @task.short_circuit(task_id="Fichiers_a_archiver")
        def fichiers_a_archiver(ti=None):
            archivage = _lire_json(ti.xcom_pull(task_ids="Chargement_fichiers")).get("archivage")
            if not archivage or not archivage.get("motif"):
                return None
            return {"source": archivage["source"], "motif": archivage["motif"], "cible": archivage["cible"]}

        Fichiers_a_archiver = fichiers_a_archiver()

        Archivage_fichiers = ExecuteurProcedureSnowflake(
            task_id="Archivage_fichiers",
            snowflake_procedure_name=cfg["procedure_archivage"][env],
            procedure_params=[
                _archivage("source"),
                _archivage("motif"),
                None,
                _archivage("cible"),
                "DEPLACE",
            ],
            **snowflake_params,
        )

        @task(task_id="Verification_archivage")
        def verification_archivage(ti=None):
            resultat = _lire_json(ti.xcom_pull(task_ids="Archivage_fichiers"))
            if resultat.get("dry_run"):
                return resultat
            if resultat.get("statut") != "SUCCESS":
                raise AirflowFailException(f"Archivage en echec ({resultat.get('statut')}) : {resultat.get('msg', resultat)}")
            return resultat

        Verification_archivage = verification_archivage()

        start >> Choix_mode >> [Detection_nouveaux_fichiers, Lancement_direct]
        Detection_nouveaux_fichiers >> Fichiers_a_traiter >> Chargement_fichiers
        Lancement_direct >> Chargement_fichiers
        Chargement_fichiers >> Fichiers_a_archiver >> Archivage_fichiers >> Verification_archivage
