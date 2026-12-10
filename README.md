# Big Data project — Upsets WTA par surface (Gr02)

## Authors
- MONOURY-HOMET Alix
- SIEWE CHEBEUSSIN Jacky

## Prerequisites
- Compte Onyxia, service **vscode-pyspark** (Python 3.13, Spark 4.3 inclus)
- Accès S3 Onyxia (identifiants injectés dans le service, ou copiés depuis *Mes fichiers → ⚙️*)
- Librairies : `pip install -r requirements.txt` (pandas, pyarrow, boto3, duckdb)

## Dataset
- Name: WTA Tennis Rankings, Results, and Stats (Jeff Sackmann / Tennis Abstract)
- URL: https://github.com/JeffSackmann/tennis_wta (récupéré via le miroir Hugging Face `Aneeshers/tennis-sackmann-archive`)
- License: CC BY-NC-SA 4.0
- Download date: 2026-11-26
- Size: 3,0 Mo — 6 fichiers `wta_matches_2021.csv` → `wta_matches_2026.csv` (14 780 matchs, 49 colonnes). La saison 2026, incomplète, est stockée mais exclue au nettoyage.

## Problem statement
À écart de classement comparable, sur quelle surface (dur, terre, gazon) les joueuses WTA moins bien classées gagnent-elles le plus souvent ? On mesure le taux d'upset sur 12 606 matchs du circuit principal 2021-2025, par surface et par tranche d'écart de classement. Résultat : le gazon (37,5 % contre 36,6 % sur dur et 35,7 % sur terre).

## S3 paths
Bucket de référence : `s3://user-a-monouryhomet-ece/bigdata_project/`
- Raw : `bronze/` — 6 CSV bruts
- Processed : `silver/matches_clean.parquet` — matchs nettoyés
- Processed : `gold/upset_by_surface.csv` et `gold/upset_by_surface_gap.csv` — résultats

Le pipeline a aussi été exécuté sur `s3://user-d-siewechebeussin-ece/bigdata_project/` (bronze, silver).

## Reproduction
```bash
# 0. Dans un service vscode-pyspark Onyxia
cd ~/work && git clone https://github.com/alixhomet/bigdata_project.git && cd bigdata_project
pip install -r requirements.txt
export S3_BUCKET=<votre-bucket>          # ex : user-a-monouryhomet-ece

# Si les identifiants S3 ont expiré (erreur InvalidAccessKeyId) :
# Onyxia → Mes fichiers → roue dentée → Renouveler les jetons, puis
# export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... AWS_SESSION_TOKEN=...
# export AWS_S3_ENDPOINT=s3.seaweedfs.adm.adaltas.cloud

python src/01_ingest.py      # data/bronze/ → S3 bronze/ (contrôle taille 1-5 Mo)
python src/02_clean.py       # bronze/ → silver/matches_clean.parquet (12 606 lignes)
python src/03_gold.py        # silver/ → gold/ (taux d'upset par surface et tranche)
python src/04_verify.py      # recalcul indépendant en DuckDB depuis bronze/ → « OK »
python src/05_benchmark.py   # mesures pandas / DuckDB / Spark et CSV / Parquet (local)
```
**Relance** : chaque script réécrit sa sortie, on peut donc relancer n'importe quelle étape seule, à condition que la précédente ait tourné. Exploration des données : `src/00_exploration.ipynb`. Preuves d'exécution : `evidence/`.
