"""
01_ingest.py — envoie les CSV bruts (data/bronze/) sur S3 (couche bronze)
Usage : python src/01_ingest.py
        S3_BUCKET=user-a-monouryhomet-ece python src/01_ingest.py   (autre bucket)
"""
import os, glob, datetime
import boto3

# 1. Paramètres
BUCKET = os.environ.get("S3_BUCKET", "user-d-siewechebeussin-ece")
SRC = "data/bronze"
PREFIX = "bigdata_project/bronze/"

# 2. Vérification de la taille (consigne : entre 1 et 5 Mo)
files = sorted(glob.glob(SRC + "/wta_matches_*.csv"))

taille = 0
for f in files:
    taille += os.path.getsize(f)

print("Taille totale :", round(taille / 1e6, 2), "Mo")

if taille < 1e6 or taille > 5e6:
    print("ERREUR : la taille doit être entre 1 et 5 Mo")
    exit()

# 3. Connexion à S3 (identifiants Onyxia dans les variables d'environnement)
s3 = boto3.client(
    "s3",
    endpoint_url="https://" + os.environ.get("AWS_S3_ENDPOINT", "s3.seaweedfs.adm.adaltas.cloud"),
    aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
    aws_session_token=os.environ.get("AWS_SESSION_TOKEN"),
)

# 4. Upload
for f in files:
    s3.upload_file(f, BUCKET, PREFIX + os.path.basename(f))
    print("Uploadé :", os.path.basename(f))

# 5. Preuve : date + contenu du bucket
print("Date :", datetime.datetime.now())

reponse = s3.list_objects_v2(Bucket=BUCKET, Prefix=PREFIX)
for fichier in reponse["Contents"]:
        print("s3://" + BUCKET + "/" + fichier["Key"], "-", fichier["Size"], "octets")