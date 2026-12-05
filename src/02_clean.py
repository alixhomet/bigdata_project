"""
02_clean.py — nettoie les CSV bruts (bronze) et écrit un fichier propre (silver)
Lit   : s3://<bucket>/bigdata_project/bronze/*.csv
Écrit : s3://<bucket>/bigdata_project/silver/matches_clean.parquet
Usage : python src/02_clean.py
        S3_BUCKET=user-a-monouryhomet-ece python src/02_clean.py   (autre bucket)
"""
import os, io, datetime
import boto3
import pandas as pd

# 1. Paramètres
BUCKET = os.environ.get("S3_BUCKET", "user-d-siewechebeussin-ece")
SRC = "bigdata_project/bronze/"
DST = "bigdata_project/silver/matches_clean.parquet"

# 2. Connexion à S3 (comme dans 01_ingest.py)
s3 = boto3.client(
    "s3",
    endpoint_url="https://" + os.environ.get("AWS_S3_ENDPOINT", "s3.seaweedfs.adm.adaltas.cloud"),
    aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
    aws_session_token=os.environ.get("AWS_SESSION_TOKEN"),
)

# 3. Lecture de tous les CSV bronze depuis S3
tables = []
for fichier in s3.list_objects_v2(Bucket=BUCKET, Prefix=SRC)["Contents"]:
    if fichier["Key"].endswith(".csv"):
        contenu = s3.get_object(Bucket=BUCKET, Key=fichier["Key"])["Body"].read()
        tables.append(pd.read_csv(io.BytesIO(contenu)))
df = pd.concat(tables, ignore_index=True)
print("Lignes brutes :", len(df))

# 4. Corrections
df["surface"] = df["surface"].str.capitalize()          # 'clay' -> 'Clay'
df["season"] = df["tourney_date"] // 10000              # 20210106 -> 2021

# 5. Règles de qualité (on retire les lignes à problème, une règle à la fois)
avant = len(df)
df = df[df["season"] != 2026]
print("- Saison 2026 (incomplète) :", avant - len(df), "lignes retirées")

avant = len(df)
df = df[~df["score"].str.contains("W/O", na=False)]
print("- Walkovers (W/O)          :", avant - len(df), "lignes retirées")

avant = len(df)
df = df[df["tourney_level"] != "D"]
print("- BJK Cup (niveau D)       :", avant - len(df), "lignes retirées")

avant = len(df)
df = df[df["winner_rank"].notna() & df["loser_rank"].notna()]
print("- Classement manquant      :", avant - len(df), "lignes retirées")

avant = len(df)
df = df[df["surface"].notna()]
print("- Surface manquante        :", avant - len(df), "lignes retirées")

# 6. Colonnes utiles + colonnes calculées
df = df[["tourney_id", "tourney_name", "tourney_date", "season", "tourney_level", "surface",
         "round", "winner_name", "winner_rank", "loser_name", "loser_rank", "score"]].copy()
df["is_upset"] = df["winner_rank"] > df["loser_rank"]
df["is_retirement"] = df["score"].str.contains("RET", na=False)

print("Lignes propres :", len(df))
print(df["surface"].value_counts().to_string())

# 7. Écriture en Parquet sur S3 (silver)
buffer = io.BytesIO()
df.to_parquet(buffer, index=False)
s3.put_object(Bucket=BUCKET, Key=DST, Body=buffer.getvalue())

# 8. Preuve
print("Date :", datetime.datetime.now())
print("Écrit : s3://" + BUCKET + "/" + DST)