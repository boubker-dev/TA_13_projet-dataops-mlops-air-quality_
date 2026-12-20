import boto3, gzip, os, time, pandas as pd
from botocore import UNSIGNED
from botocore.config import Config

STATIONS = [3054095, 3171796, 2851582]
ANNEES = [2024, 2025, 2026]
BUCKET = "openaq-data-archive"
CACHE = "ml/data/raw"
os.makedirs(CACHE, exist_ok=True)

s3 = boto3.client("s3", config=Config(signature_version=UNSIGNED, retries={"max_attempts": 10, "mode": "adaptive"}))

def telecharger(cle, chemin):
    for essai in range(5):
        try:
            s3.download_file(BUCKET, cle, chemin)
            return True
        except Exception as e:
            print("  coupure, nouvel essai dans 10 s...", type(e).__name__)
            time.sleep(10)
    return False

for sid in STATIONS:
    for an in ANNEES:
        n = 0
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=f"records/csv.gz/locationid={sid}/year={an}/"):
            for obj in page.get("Contents", []):
                chemin = os.path.join(CACHE, os.path.basename(obj["Key"]))
                if not os.path.exists(chemin):
                    telecharger(obj["Key"], chemin)
                n += 1
        print(f"Station {sid} - {an} : {n} fichiers")

fichiers = [os.path.join(CACHE, f) for f in os.listdir(CACHE) if f.endswith(".csv.gz")]
brut = pd.concat((pd.read_csv(f, compression="gzip") for f in fichiers), ignore_index=True)
brut.to_csv("ml/data/openaq_maroc_brut.csv", index=False, encoding="utf-8-sig")

brut["datetime"] = pd.to_datetime(brut["datetime"], utc=True).dt.floor("h")
table = brut.pivot_table(index=["location_id", "location", "lat", "lon", "datetime"],
                         columns="parameter", values="value", aggfunc="mean").reset_index()
table.to_csv("ml/data/openaq_maroc.csv", index=False)

print("Lignes :", len(table))
print("Colonnes :", table.columns.tolist())
print(table.groupby("location")["datetime"].agg(["min", "max", "count"]))
