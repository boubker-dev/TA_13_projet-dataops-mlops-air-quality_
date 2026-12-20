import pandas as pd, pytest
from sklearn.ensemble import RandomForestRegressor

FEATURES = ["pm1", "pm25", "relativehumidity", "temperature", "heure", "jour_semaine", "mois",
            "pm25_lag1", "pm25_lag3", "pm25_lag24", "pm25_moy24h"]

@pytest.fixture(scope="module")
def jeux():
    return {f: pd.read_csv(f"ml/data/{f}.csv", parse_dates=["datetime"]) for f in ["train", "val", "test"]}

def test_jeux_non_vides(jeux):
    assert all(len(d) > 0 for d in jeux.values())

def test_colonnes_presentes(jeux):
    for d in jeux.values():
        assert set(FEATURES + ["cible_pm25", "classe"]).issubset(d.columns)

def test_pas_de_manquants_sur_cible(jeux):
    for d in jeux.values():
        assert d["cible_pm25"].notna().all() and d["pm25_lag1"].notna().all()

def test_valeurs_physiques(jeux):
    for d in jeux.values():
        assert d["pm25"].between(0, 1000).all()
        assert d["relativehumidity"].between(0, 100).all()

def test_classes_valides(jeux):
    for d in jeux.values():
        assert set(d["classe"].dropna()) <= {"bon", "moyen", "mauvais"}

def test_ordre_chronologique(jeux):
    assert jeux["train"]["datetime"].max() < jeux["val"]["datetime"].min()
    assert jeux["val"]["datetime"].max() < jeux["test"]["datetime"].min()

def test_pas_de_doublons(jeux):
    for d in jeux.values():
        assert not d.duplicated(["location_id", "datetime"]).any()

def test_pas_de_fuite_cible(jeux):
    for d in jeux.values():
        assert "cible_pm25" not in FEATURES and "classe" not in FEATURES

def test_compatible_sklearn(jeux):
    tr = jeux["train"].dropna(subset=FEATURES)
    RandomForestRegressor(n_estimators=5, random_state=0).fit(tr[FEATURES], tr["cible_pm25"])
