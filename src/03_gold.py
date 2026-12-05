"""
03_gold.py — calcule le taux d'upset par surface, à écart de classement comparable (gold)
Lit   : s3://<bucket>/bigdata_project/silver/matches_clean.parquet
Écrit : s3://<bucket>/bigdata_project/gold/upset_by_surface_gap.csv   (détail surface x tranche)
        s3://<bucket>/bigdata_project/gold/upset_by_surface.csv       (résultat final par surface)

"""
import os, io, datetime
import boto3
import numpy as np
import pandas as pd

# 1. Paramètres
BUCKET = os.environ.get("S3_BUCKET", "user-d-siewechebeussin-ece")
SRC = "bigdata_project/silver/matches_clean.parquet"
DST_DETAIL = "bigdata_project/gold/upset_by_surface_gap.csv"
DST_FINAL = "bigdata_project/gold/upset_by_surface.csv"

# 2. Connexion à S3
s3 = boto3.client(
    "s3",
    endpoint_url="https://" + os.environ.get("AWS_S3_ENDPOINT", "s3.seaweedfs.adm.adaltas.cloud"),
    aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
    aws_session_token=os.environ.get("AWS_SESSION_TOKEN"),
)

# 3. Lecture du silver
contenu = s3.get_object(Bucket=BUCKET, Key=SRC)["Body"].read()
df = pd.read_parquet(io.BytesIO(contenu))
print("Matchs (silver) :", len(df))

# 4. Écart de classement : ratio meilleur / moins bon classement, en log
#    ex : n°10 vs n°20 -> ln(2) = 0.69 ; n°100 vs n°110 -> ln(1.1) = 0.10
mieux_classee = df[["winner_rank", "loser_rank"]].min(axis=1)
moins_classee = df[["winner_rank", "loser_rank"]].max(axis=1)
df["ecart"] = np.log(moins_classee / mieux_classee)

# 5. Trois tranches d'écart, de même taille (tiers des matchs)
df["tranche"] = pd.qcut(df["ecart"], 3, labels=["1_faible", "2_moyen", "3_fort"])
print("\nBornes des tranches (ratio de classement) :")
print(df.groupby("tranche", observed=True)["ecart"].agg(["min", "max"]).apply(np.exp).round(2).to_string())

# 6. Taux d'upset par surface et par tranche + intervalle de confiance à 95 % (Wilson)
detail = df.groupby(["surface", "tranche"], observed=True).agg(
    matchs=("is_upset", "size"), upsets=("is_upset", "sum")).reset_index()
detail["taux_upset"] = detail["upsets"] / detail["matchs"]

z = 1.96
n, p = detail["matchs"], detail["taux_upset"]
centre = (p + z**2 / (2 * n)) / (1 + z**2 / n)
marge = z * np.sqrt(p * (1 - p) / n + z**2 / (4 * n**2)) / (1 + z**2 / n)
detail["ic95_bas"] = centre - marge
detail["ic95_haut"] = centre + marge

# 7. Résultat final : taux standardisé = moyenne des 3 tranches
#    (chaque surface est pesée avec la même répartition d'écarts -> comparaison à écart comparable)
final = detail.groupby("surface").agg(
    matchs=("matchs", "sum"), taux_brut_upsets=("upsets", "sum"),
    taux_standardise=("taux_upset", "mean")).reset_index()
final["taux_brut"] = final["taux_brut_upsets"] / final["matchs"]
final = final[["surface", "matchs", "taux_brut", "taux_standardise"]]
final = final.sort_values("taux_standardise", ascending=False)

print("\nTaux d'upset par surface et tranche d'écart :")
print(detail.round(3).to_string(index=False))
print("\nRésultat final (classé du plus d'upsets au moins) :")
print(final.round(3).to_string(index=False))

# 8. Écriture du gold sur S3
s3.put_object(Bucket=BUCKET, Key=DST_DETAIL, Body=detail.round(4).to_csv(index=False))
s3.put_object(Bucket=BUCKET, Key=DST_FINAL, Body=final.round(4).to_csv(index=False))

# 9. Preuve
print("\nDate :", datetime.datetime.now())
print("Écrit : s3://" + BUCKET + "/" + DST_DETAIL)
print("Écrit : s3://" + BUCKET + "/" + DST_FINAL)