import csv
from datetime import datetime, timedelta, timezone
from io import StringIO

from airflow.decorators import dag, task
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook

PAYS = ["FR", "DE", "GB", "ES", "IT", "BE"]


@dag(
    dag_id="dagetl",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    schedule="@once",
    catchup=False,
    max_active_runs=1,
)
def dagetl():
    @task(retries=3, retry_delay=timedelta(seconds=10))
    def extraire():
        http = HttpHook(method="GET", http_conn_id="source_csv")
        reponse = http.run("data.csv", extra_options={"timeout": 15})
        return reponse.content.decode("utf-8-sig")

    @task
    def transformer(texte):
        lignes = csv.DictReader(StringIO(texte))
        if not {"country", "packet_size"}.issubset(lignes.fieldnames or []):
            raise ValueError("Colonnes country ou packet_size manquantes")

        totaux = {}
        for ligne in lignes:
            pays = ligne["country"].strip().upper()
            if pays in PAYS:
                taille = int(ligne["packet_size"])
                totaux[pays] = totaux.get(pays, 0) + taille
        return totaux

    @task
    def charger(totaux):
        base = PostgresHook(postgres_conn_id="entrepot")
        connexion = base.get_conn()
        try:
            with connexion, connexion.cursor() as curseur:
                curseur.execute("""
                    CREATE TABLE IF NOT EXISTS dim_pays (
                        code CHAR(2) PRIMARY KEY
                    );
                    CREATE TABLE IF NOT EXISTS dim_mesure (
                        nom TEXT PRIMARY KEY
                    );
                    CREATE TABLE IF NOT EXISTS faits (
                        pays CHAR(2) REFERENCES dim_pays(code),
                        mesure TEXT REFERENCES dim_mesure(nom),
                        total BIGINT NOT NULL,
                        PRIMARY KEY (pays, mesure)
                    );
                """)
                curseur.executemany(
                    "INSERT INTO dim_pays VALUES (%s) ON CONFLICT DO NOTHING",
                    [(pays,) for pays in PAYS],
                )
                curseur.execute("""
                    INSERT INTO dim_mesure VALUES ('packet_size')
                    ON CONFLICT DO NOTHING
                """)
                # Le CSV contient le jeu complet. Une relance remplace les totaux.
                curseur.execute("DELETE FROM faits WHERE mesure = 'packet_size'")
                curseur.executemany(
                    "INSERT INTO faits VALUES (%s, 'packet_size', %s)",
                    list(totaux.items()),
                )
        finally:
            connexion.close()

    charger(transformer(extraire()))


dagetl()
