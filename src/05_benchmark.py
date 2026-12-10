"""
05_benchmark.py — mesures qui justifient les choix techniques du pipeline
1) Moteur de calcul : pandas (retenu) vs DuckDB vs Spark (alternatives)
   sur le même calcul : lecture des 6 CSV bruts + taux d'upset par surface
2) Format du silver : Parquet (retenu) vs CSV -> taille et temps de lecture
Chaque mesure est répétée 5 fois, on garde la médiane.
Les fichiers sont lus en local (data/bronze/) pour comparer les moteurs sans le bruit du réseau S3.
Usage : python src/05_benchmark.py
"""
import os, time, glob, socket, datetime, statistics, tempfile
import pandas as pd
import duckdb

FICHIERS = sorted(glob.glob("data/bronze/wta_matches_*.csv"))
REPET = 5


def chrono(fonction):
    """Lance la fonction REPET fois, renvoie (médiane en secondes, dernier résultat)."""
    temps = []
    for _ in range(REPET):
        t0 = time.perf_counter()
        resultat = fonction()
        temps.append(time.perf_counter() - t0)
    return statistics.median(temps), resultat


print("Date :", datetime.datetime.now())
print("Service :", socket.gethostname())
print(f"Données : {len(FICHIERS)} fichiers CSV, {sum(os.path.getsize(f) for f in FICHIERS) / 1e6:.1f} Mo")
print(f"Chaque mesure = médiane de {REPET} exécutions\n")

# ----------------------------------------1. Moteurs-----------------------------
def avec_pandas():
    df = pd.concat([pd.read_csv(f) for f in FICHIERS], ignore_index=True)
    df = df[df["winner_rank"].notna() & df["loser_rank"].notna()]
    df["is_upset"] = df["winner_rank"] > df["loser_rank"]
    return df.groupby(df["surface"].str.capitalize())["is_upset"].mean().round(4).to_dict()


def avec_duckdb():
    return dict(duckdb.sql("""
        SELECT upper(left(surface,1)) || lower(substr(surface,2)) AS surface,
               round(avg((winner_rank > loser_rank)::INT), 4)
        FROM read_csv('data/bronze/wta_matches_*.csv', union_by_name=true,
                      types={'winner_rank':'DOUBLE','loser_rank':'DOUBLE'})
        WHERE winner_rank IS NOT NULL AND loser_rank IS NOT NULL AND surface IS NOT NULL
        GROUP BY 1
    """).fetchall())


resultats = []
t, res_pandas = chrono(avec_pandas)
resultats.append(("pandas (retenu)", t, None))
t, res_duckdb = chrono(avec_duckdb)
resultats.append(("DuckDB", t, None))


try:
    from pyspark.sql import SparkSession, functions as F
    t0 = time.perf_counter()
    spark = (SparkSession.builder.master("local[2]").appName("benchmark")
             .config("spark.driver.memory", "1g")
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    demarrage = time.perf_counter() - t0

    def avec_spark():
        df = spark.read.csv(FICHIERS, header=True, inferSchema=True)
        df = df.filter(F.col("winner_rank").isNotNull() & F.col("loser_rank").isNotNull())
        df = df.withColumn("is_upset", (F.col("winner_rank") > F.col("loser_rank")).cast("int"))
        rows = df.groupBy(F.initcap("surface").alias("s")).agg(F.avg("is_upset").alias("t")).collect()
        return {r["s"]: round(r["t"], 4) for r in rows if r["s"]}

    t, res_spark = chrono(avec_spark)
    resultats.append(("Spark (calcul seul)", t, None))
    resultats.append(("Spark (avec démarrage session)", t + demarrage, None))
    spark.stop()
except Exception as e:
    print("Spark indisponible :", e)
    res_spark = None

print("1) Même calcul (lecture des CSV bruts + taux d'upset par surface)")
base = resultats[0][1]
for nom, t, _ in resultats:
    print(f"   {nom:<32} {t:7.3f} s   (x{t / base:.1f} vs pandas)")
memes = res_pandas == res_duckdb and (res_spark is None or res_spark == res_pandas)
print("   Résultats identiques entre moteurs :", "oui" if memes else f"NON {res_pandas} {res_duckdb} {res_spark}")

# ------------------------------------- 2. Formats-------------------------------------------------
# on reconstruit le silver (mêmes règles que 02_clean.py) pour comparer les deux formats sur la vraie table
silver = pd.concat([pd.read_csv(f) for f in FICHIERS], ignore_index=True)
silver["surface"] = silver["surface"].str.capitalize()
silver["season"] = silver["tourney_date"] // 10000
silver = silver[(silver["season"] != 2026) & ~silver["score"].str.contains("W/O", na=False)
                & (silver["tourney_level"] != "D") & silver["winner_rank"].notna()
                & silver["loser_rank"].notna() & silver["surface"].notna()]
silver = silver[["tourney_id", "tourney_name", "tourney_date", "season", "tourney_level", "surface", "round",
                 "winner_name", "winner_rank", "loser_name", "loser_rank", "score"]].copy()
silver["is_upset"] = silver["winner_rank"] > silver["loser_rank"]
silver["is_retirement"] = silver["score"].str.contains("RET", na=False)
with tempfile.TemporaryDirectory() as tmp:
    f_csv = os.path.join(tmp, "silver.csv")
    f_parquet = os.path.join(tmp, "silver.parquet")
    silver.to_csv(f_csv, index=False)
    silver.to_parquet(f_parquet, index=False)

    def lire_csv():
        return pd.read_csv(f_csv)

    def lire_parquet():
        return pd.read_parquet(f_parquet)

    def lire_csv_3_colonnes():
        return pd.read_csv(f_csv, usecols=["surface", "winner_rank", "loser_rank"])

    def lire_parquet_3_colonnes():
        return pd.read_parquet(f_parquet, columns=["surface", "winner_rank", "loser_rank"])

    t_csv, _ = chrono(lire_csv)
    t_parquet, _ = chrono(lire_parquet)
    t_csv_cols, _ = chrono(lire_csv_3_colonnes)
    t_pq_cols, _ = chrono(lire_parquet_3_colonnes)

    taille_csv = os.path.getsize(f_csv) / 1e6
    taille_pq = os.path.getsize(f_parquet) / 1e6

print(f"\n2) Format du silver ({len(silver)} lignes, {silver.shape[1]} colonnes)")
print(f"   {'':<28} {'CSV':>10} {'Parquet':>10}")
print(f"   {'Taille (Mo)':<28} {taille_csv:10.2f} {taille_pq:10.2f}   (Parquet {taille_csv / taille_pq:.1f}x plus léger)")
print(f"   {'Lecture complète (s)':<28} {t_csv:10.3f} {t_parquet:10.3f}   (Parquet {t_csv / t_parquet:.1f}x plus rapide)")
print(f"   {'Lecture de 3 colonnes (s)':<28} {t_csv_cols:10.3f} {t_pq_cols:10.3f}   (Parquet {t_csv_cols / t_pq_cols:.1f}x plus rapide)")