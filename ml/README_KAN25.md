# KAN-25 - Preparation des donnees ML (qualite de l'air)

## Source
- OpenAQ (archive AWS publique, sans compte), mesures horaires reelles.
- 3 stations au Maroc : Marrakech-Residence Mima, Melilla/Nador, UM6P Benguerir. Periode : mai 2024 - 2026.
- 42 317 lignes brutes, 42 242 apres preparation.
- Ces donnees remplacent temporairement les donnees PostgreSQL du pipeline (KAN-15) ; la validation finale se fera sur les donnees du pipeline.

## Scripts
| Fichier | Role |
|---|---|
| ml/download_openaq.py | Telechargement OpenAQ (cache local, reprise apres coupure) |
| ml/prepare_data.py | Nettoyage, features, cible, decoupage, log MLflow |
| ml/eda.py | Analyse exploratoire (ml/eda/*.png, resume.txt) |
| ml/test_data.py | 9 tests de validation (pytest) |

Execution : `python ml/download_openaq.py`, `python ml/prepare_data.py`, `python ml/eda.py`, `python -m pytest ml/test_data.py -v`

## Dictionnaire des variables
| Variable | Unite | Description |
|---|---|---|
| location_id, location | - | Identifiant et nom de la station |
| lat, lon | degres | Position GPS |
| datetime | UTC | Date et heure de la mesure |
| pm1 / pm25 / pm10 | ug/m3 | Particules < 1 / 2,5 / 10 um |
| relativehumidity | % | Humidite relative |
| temperature | degC | Temperature |
| heure, jour_semaine, mois | - | Features calendaires |
| pm25_lag1, pm25_lag3, pm25_lag24 | ug/m3 | PM2.5 il y a 1 h, 3 h, 24 h (meme station) |
| pm25_moy24h | ug/m3 | Moyenne glissante PM2.5 sur 24 h |
| cible_pm25 | ug/m3 | **Cible regression** : PM2.5 de l'heure suivante (H+1) |
| classe | - | **Cible classification** : bon (<=12), moyen (<=35,4), mauvais (>35,4), seuils EPA |

Features retenues : pm1, pm25, relativehumidity, temperature, heure, jour_semaine, mois, pm25_lag1, pm25_lag3, pm25_lag24, pm25_moy24h.
pm10 est exclu : 79,5 % de valeurs manquantes (une seule station le mesure). um003 est supprime (non pertinent).

## Transformations
1. Valeurs impossibles (PM < 0 ou > 1000) remplacees par des manquants.
2. Trous de 3 h maximum interpoles lineairement, station par station.
3. Lignes sans PM2.5, sans historique ou sans cible supprimees.
4. Decoupage chronologique 70/15/15 : train 29 570, validation 6 335, test 6 337 (coupures 2026-05-27 et 2026-09-14).
5. Aucune normalisation appliquee ici : a faire dans le pipeline du modele, ajustee sur le train uniquement.

## Analyse exploratoire
- 0 doublon ; aucun manque sur pm25, pm1, temperature, humidite.
- Marrakech la plus polluee (PM2.5 moyen 21,1 contre 13,7 et 14,5).
- Pics extremes conserves (max 499 ug/m3) : episodes reels possibles.
- Classes desequilibrees : moyen 50 %, bon 43 %, mauvais 8 % -> ponderation des classes conseillee.

## Absence de fuite de donnees
- Les features n'utilisent que le passe (lags, moyenne glissante) ; la cible est le futur (H+1).
- Le decoupage respecte l'ordre du temps ; cible et classe ne sont jamais des features.

## Limites
- 3 stations seulement, periodes de couverture differentes.
- Pas de NO2 ni d'O3 dans ces stations ; pas d'etiquettes d'anomalies (celles de KAN-13 viendront du pipeline et seront heuristiques).

## MLflow
Experience `kan25-preparation-donnees` : runs `prep-openaq-maroc` (parametres, volumes, jeux CSV) et `eda-openaq-maroc` (graphiques).
