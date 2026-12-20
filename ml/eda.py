import pandas as pd, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt, mlflow

df = pd.read_csv("ml/data/openaq_maroc.csv", parse_dates=["datetime"]).drop(columns=["um003"], errors="ignore")
prep = pd.concat([pd.read_csv(f"ml/data/{f}.csv") for f in ["train", "val", "test"]])
vars_ = ["pm1", "pm10", "pm25", "relativehumidity", "temperature"]
out = "ml/eda"

# 1. Resume : types, manquants, doublons, statistiques
with open(f"{out}/resume.txt", "w", encoding="utf8") as f:
    f.write(f"Lignes : {len(df)}\nDoublons (station+date) : {df.duplicated(['location_id','datetime']).sum()}\n\n")
    f.write("Valeurs manquantes (%) :\n" + (df[vars_].isna().mean()*100).round(1).to_string() + "\n\n")
    f.write("Statistiques :\n" + df[vars_].describe().round(1).to_string() + "\n\n")
    f.write("Par station :\n" + df.groupby("location")["pm25"].describe().round(1).to_string())

# 2. Distributions
fig, ax = plt.subplots(2, 3, figsize=(14, 8))
for a, v in zip(ax.flat, vars_):
    df[v].dropna().clip(upper=df[v].quantile(0.99)).hist(bins=50, ax=a); a.set_title(v)
ax.flat[-1].axis("off"); plt.tight_layout(); plt.savefig(f"{out}/distributions.png"); plt.close()

# 3. Classes
prep["classe"].value_counts().plot.bar(title="Distribution des classes (PM2.5 h+1)")
plt.tight_layout(); plt.savefig(f"{out}/classes.png"); plt.close()

# 4. Evolution PM2.5 par station (moyenne journaliere)
for loc, d in df.groupby("location"):
    d.set_index("datetime")["pm25"].resample("D").mean().plot(label=loc, figsize=(14, 5))
plt.legend(); plt.title("PM2.5 moyen journalier"); plt.tight_layout(); plt.savefig(f"{out}/pm25_temps.png"); plt.close()

# 5. PM2.5 selon l'heure
df.groupby(df["datetime"].dt.hour)["pm25"].mean().plot.bar(title="PM2.5 moyen selon l'heure (UTC)")
plt.tight_layout(); plt.savefig(f"{out}/pm25_heure.png"); plt.close()

# 6. Correlations
c = prep[vars_ + ["pm25_lag1", "pm25_lag24", "pm25_moy24h", "cible_pm25"]].corr()
plt.figure(figsize=(9, 7)); plt.imshow(c, cmap="coolwarm", vmin=-1, vmax=1); plt.colorbar()
plt.xticks(range(len(c)), c.columns, rotation=90); plt.yticks(range(len(c)), c.columns)
for i in range(len(c)):
    for j in range(len(c)):
        plt.text(j, i, f"{c.iloc[i,j]:.2f}", ha="center", va="center", fontsize=7)
plt.title("Correlations"); plt.tight_layout(); plt.savefig(f"{out}/correlations.png"); plt.close()

print(open(f"{out}/resume.txt", encoding="utf8").read())
mlflow.set_tracking_uri("http://localhost:5000")
mlflow.set_experiment("kan25-preparation-donnees")
with mlflow.start_run(run_name="eda-openaq-maroc"):
    try:
        mlflow.log_artifacts(out, artifact_path="eda")
    except Exception as e:
        print("Artefacts non envoyes :", e)
print("OK - graphiques dans ml/eda")
