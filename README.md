# Projet ETL - ETLE515

Nom : CHERIF Amedyoussef  
Formation : EPSI Paris - B3 DEVIA

## Objectif du projet

Le but de ce projet est de réaliser un traitement ETL avec
Apache Airflow, Docker et PostgreSQL.

Le traitement consiste à récupérer les données d'un fichier CSV,
additionner les valeurs de packet_size par pays puis enregistrer
les résultats dans une base de données PostgreSQL.

## Outils utilisés

- Docker
- Apache Airflow
- Python
- PostgreSQL

## Structure du projet

- compose.yaml : configuration des conteneurs Docker.
- dagetl.py : extraction, transformation et chargement des données.
- connections.json : configuration des connexions Airflow.

## Modèle en étoile

La base de données contient trois tables :

- dim_pays : dimension des pays.
- dim_mesure : dimension des mesures.
- faits : stockage des résultats des calculs.

## Lancement du projet

Ouvrir Docker Desktop puis PowerShell.

Cloner le dépôt :

```powershell
git clone https://github.com/chesterDyou/ETLE515-CHERIF-amed.git
cd ETLE515-CHERIF-amed
```

Définir un mot de passe local pour la première installation :

```powershell
$env:POSTGRES_PASSWORD = [guid]::NewGuid().ToString("N")
```

Démarrer les conteneurs :

```powershell
docker compose up -d --scale http=3
```

## Vérification des résultats

Après le démarrage et l'exécution du DAG, afficher les tables :

```powershell
docker compose exec postgres psql -U etl -d entrepot -c "\dt"
```

Afficher les résultats :

```powershell
docker compose exec postgres psql -U etl -d entrepot -c "SELECT * FROM faits ORDER BY pays;"
```

## Résultats obtenus

| Pays | Mesure | Total |
|------|--------|-------|
| DE | packet_size | 1314 |
| ES | packet_size | 4878 |
| FR | packet_size | 92 |
| GB | packet_size | 5614 |
