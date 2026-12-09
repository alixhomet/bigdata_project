"""
04_verify.py — vérification indépendante du gold
Recalcule les taux d'upset AVEC UN AUTRE OUTIL (DuckDB / SQL au lieu de pandas)
et DEPUIS UN AUTRE POINT DE DÉPART (les CSV bruts du bronze, pas le silver),
puis compare avec le fichier gold produit par 03_gold.py.
Usage : python src/04_verify.py
        S3_BUCKET=user-a-monouryhomet-ece python src/04_verify.py   
"""
import os, datetime
import duckdb

# 1. Paramètres
BUCKET = os.environ.get("S3_BUCKET", "user-d-siewechebeussin-ece")
BRONZE = f"s3://{BUCKET}/bigdata_project/bronze/wta_matches_*.csv"
GOLD = f"s3://{BUCKET}/bigdata_project/gold/upset_by_surface_gap.csv"

# 2. Connexion DuckDB à S3
con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute(f"""
    CREATE SECRET (TYPE S3,
        KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}',
        SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}',
        SESSION_TOKEN '{os.environ.get("AWS_SESSION_TOKEN", "")}',
        ENDPOINT '{os.environ.get("AWS_S3_ENDPOINT", "s3.seaweedfs.adm.adaltas.cloud")}',
        REGION 'us-east-1', URL_STYLE 'path')
""")

# 3. Nettoyage refait en SQL, directement sur les CSV bruts
con.execute(f"""
    CREATE TABLE propre AS
    SELECT upper(left(surface, 1)) || lower(substr(surface, 2))          AS surface,
           winner_rank > loser_rank                                      AS is_upset,
           ln(greatest(winner_rank, loser_rank) / least(winner_rank, loser_rank)) AS ecart
    FROM read_csv('{BRONZE}', union_by_name = true,
                  types = {{'winner_rank': 'DOUBLE', 'loser_rank': 'DOUBLE'}})
    WHERE tourney_date // 10000 BETWEEN 2021 AND 2025          -- sans 2026
      AND score NOT ILIKE '%W/O%'                               -- sans walkovers
      AND tourney_level <> 'D'                                  -- sans BJK Cup
      AND winner_rank IS NOT NULL AND loser_rank IS NOT NULL    -- classements connus
      AND surface IS NOT NULL
""")
n = con.execute("SELECT COUNT(*) FROM propre").fetchone()[0]
print("Matchs propres (recalcul SQL) :", n)

# 4. Mêmes tranches (tiers des matchs), puis taux d'upset par surface et tranche
verif = con.execute("""
    WITH bornes AS (
        SELECT quantile_cont(ecart, 1/3) AS q1, quantile_cont(ecart, 2/3) AS q2 FROM propre
    )
    SELECT surface,
           CASE WHEN ecart <= q1 THEN '1_faible' WHEN ecart <= q2 THEN '2_moyen' ELSE '3_fort' END AS tranche,
           COUNT(*) AS matchs,
           AVG(is_upset::INT) AS taux_verif
    FROM propre, bornes
    GROUP BY ALL
""").df()

# 5. Comparaison avec le gold produit par 03_gold.py
gold = con.execute(f"SELECT surface, tranche, matchs AS matchs_gold, taux_upset AS taux_gold FROM read_csv('{GOLD}')").df()
comp = gold.merge(verif, on=["surface", "tranche"]).sort_values(["surface", "tranche"])
comp["ecart_taux"] = (comp["taux_gold"] - comp["taux_verif"]).abs()

print("\nComparaison gold (pandas) / vérification (DuckDB) :")
print(comp.round(4).to_string(index=False))

ok = n == 12606 and len(comp) == 9 and (comp["matchs_gold"] == comp["matchs"]).all() and (comp["ecart_taux"] < 0.001).all()
print("\nRésultat :", "OK - les deux calculs concordent" if ok else "ERREUR - les calculs divergent")

# 6. Preuve
print("Date :", datetime.datetime.now())
print("Bronze lu :", BRONZE)
print("Gold comparé :", GOLD)