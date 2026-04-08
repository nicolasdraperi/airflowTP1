from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
import requests

def verifier_apis():
    try:
        r1 = requests.get("https://api.open-meteo.com/v1/forecast?latitude=48.8566&longitude=2.3522")
        r2 = requests.get("https://odre.opendatasoft.com/api/explore/v2.1/catalog/datasets/eco2mix-regional-cons-def/records?limit=1")

        if r1.status_code == 200 and r2.status_code == 200:
            print("APIs OK")
        else:
            raise Exception("API indisponible")
    except Exception as e:
        raise Exception(f"Erreur API : {e}")

def collecter_meteo():
    regions = {
        "paris": (48.8566, 2.3522),
        "lyon": (45.75, 4.85),
        "marseille": (43.3, 5.37),
        "lille": (50.63, 3.06),
        "bordeaux": (44.84, -0.58),
    }

    meteo_data = {}

    for region, (lat, lon) in regions.items():
        url = f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}&daily=sunshine_duration,wind_speed_10m_max&timezone=Europe/Paris&forecast_days=1"
        res = requests.get(url).json()

        meteo_data[region] = {
            "sunshine_hours": res["daily"]["sunshine_duration"][0] / 3600,
            "wind_speed": res["daily"]["wind_speed_10m_max"][0]
        }

    print("Météo collectée :", meteo_data)
    return meteo_data


def collecter_energie():
    url = "https://odre.opendatasoft.com/api/explore/v2.1/catalog/datasets/eco2mix-regional-cons-def/records?limit=10&timezone=Europe%2FParis"
    res = requests.get(url).json()

    energie_data = []

    for item in res["results"]:
        energie_data.append({
            "region": item["libelle_region"],
            "solaire": item.get("solaire", 0),
            "eolien": item.get("eolien", 0),
            "consommation": item.get("consommation", 0)
        })

    print("Énergie collectée :", energie_data)
    return energie_data


def analyser_correlation(**context):
    meteo = context["ti"].xcom_pull(task_ids="collecter_meteo_regions")
    energie = context["ti"].xcom_pull(task_ids="collecter_production_electrique")

    result = []

    for region, data in meteo.items():
        for e in energie:
            if region.lower() in e["region"].lower():
                result.append({
                    "region": region,
                    "sunshine": data["sunshine_hours"],
                    "solaire": e["solaire"]
                })

    print("Corrélation :", result)
    return result


def generer_rapport(**context):
    data = context["ti"].xcom_pull(task_ids="analyser_correlation")

    print("=== RAPPORT ÉNERGIE ===")
    for d in data:
        print(f"{d['region']} → soleil: {d['sunshine']}h | solaire: {d['solaire']} MW")

# taches
with DAG(
    dag_id="energie_meteo_dag",
    start_date=datetime(2024, 1, 1),
    schedule="0 6 * * *",
    catchup=False,
    tags=["energie", "meteo", "tp"]
) as dag:

    t1 = PythonOperator(
        task_id="verifier_apis",
        python_callable=verifier_apis
    )

    t2 = PythonOperator(
        task_id="collecter_meteo_regions",
        python_callable=collecter_meteo
    )

    t3 = PythonOperator(
        task_id="collecter_production_electrique",
        python_callable=collecter_energie
    )

    t4 = PythonOperator(
        task_id="analyser_correlation",
        python_callable=analyser_correlation
    )

    t5 = PythonOperator(
        task_id="generer_rapport_energie",
        python_callable=generer_rapport
    )

    # dépendances
    t1 >> [t2, t3] >> t4 >> t5