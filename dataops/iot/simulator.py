"""KAN-7 — Simuler des mesures IoT conformes au sujet, une ligne JSON par mesure.

Exemple depuis la racine du dépôt :
    python -m dataops.iot.simulator --sensors 3 --count 10 --interval 0 --seed 42

La graine reproduit les valeurs, les pics et les emplacements. L'heure reste
celle de la collecte pour permettre la mesure de latence en aval. Les plages
sont des hypothèses de simulation et ne constituent pas des seuils sanitaires.
"""

import argparse
from datetime import datetime, timezone
import json
import math
import random
import re
import time


FIELDS = {"sensor_id", "timestamp", "location", "measurements", "status"}
POLLUTANTS = ("pm2_5", "pm10", "no2", "o3")
MEASUREMENTS = {*POLLUTANTS, "temperature", "humidity"}


def _finite(value: object) -> bool:
    # En Python, les booléens sont aussi des entiers. Les refuser explicitement.
    return type(value) is int or (type(value) is float and math.isfinite(value))


def validate_event(event: dict) -> None:
    """Valider un message du simulateur ou lever ValueError en cas d'écart."""
    if not isinstance(event, dict) or event.keys() != FIELDS:
        raise ValueError("Champs racine non conformes au contrat IoT")
    sensor_id = event["sensor_id"]
    if not isinstance(sensor_id, str) or not re.fullmatch(r"CAP_[0-9]{3,}", sensor_id):
        raise ValueError("Identifiant de capteur invalide")
    if event["status"] != "active":
        raise ValueError("Le simulateur émet uniquement des capteurs actifs")

    # Accepter aussi l'horodatage à la seconde de l'exemple du professeur.
    stamp = event["timestamp"]
    if not isinstance(stamp, str) or not re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{3})?Z", stamp
    ):
        raise ValueError("Horodatage UTC attendu, terminé par Z")
    datetime.fromisoformat(stamp)  # Vérifier également la validité du calendrier.

    loc = event["location"]
    if not isinstance(loc, dict) or loc.keys() != {"lat", "lon"}:
        raise ValueError("Coordonnées lat et lon requises")
    for key, limit in (("lat", 90), ("lon", 180)):
        if not _finite(loc[key]) or abs(loc[key]) > limit:
            raise ValueError(f"Coordonnée {key} invalide")

    data = event["measurements"]
    if not isinstance(data, dict) or data.keys() != MEASUREMENTS:
        raise ValueError("Les six mesures du contrat sont requises")
    if not all(_finite(value) for value in data.values()):
        raise ValueError("Les mesures doivent être des nombres finis")
    if any(data[key] < 0 for key in POLLUTANTS) or data["pm10"] < data["pm2_5"]:
        raise ValueError("Concentrations de polluants incohérentes")
    if not 0 <= data["humidity"] <= 100 or data["temperature"] < -273.15:
        raise ValueError("Humidité ou température invalide")


def encode_event(event: dict) -> str:
    """Sérialiser une mesure validée, sans NaN, infini ni saut de ligne."""
    validate_event(event)
    return json.dumps(event, allow_nan=False, separators=(",", ":"))


class Simulator:
    """Faire tourner les capteurs à tour de rôle sur des sites fictifs près d'Agadir."""

    def __init__(self, sensors: int = 3, seed: int | None = None, anomaly_rate: float = 0.1):
        if type(sensors) is not int or sensors < 1:
            raise ValueError("Le nombre de capteurs doit être un entier positif")
        if not _finite(anomaly_rate) or not 0 <= anomaly_rate <= 1:
            raise ValueError("La probabilité d'un pic doit être comprise entre 0 et 1")
        self._sensors = sensors
        self._index = 0
        self._anomaly_rate = anomaly_rate
        self._rng = random.Random(None if seed is None else f"mesures-{seed}")
        # Isoler le tirage des pics des autres paramètres de la simulation.
        self._peaks = random.Random(seed)
        self._side = max(30, math.isqrt(sensors - 1) + 1)

    def next_event(self) -> dict:
        """Produire un événement avec des concentrations en µg/m³, °C et %."""
        index = self._index
        self._index = (index + 1) % self._sensors
        # Une grille fixe permet de retrouver un capteur au même emplacement.
        row, col = divmod(index, self._side)
        lat = 30.40 + row * 0.06 / self._side
        lon = -9.60 + col * 0.06 / self._side
        peak = self._peaks.random() < self._anomaly_rate
        uniform = self._rng.uniform
        pm25 = round(uniform(80, 160) if peak else uniform(4, 20), 2)
        return {
            "sensor_id": f"CAP_{index + 1:03d}",
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "location": {"lat": round(lat, 5), "lon": round(lon, 5)},
            "measurements": {
                "pm2_5": pm25,
                "pm10": round(pm25 + uniform(4, 24), 2),
                "no2": round(uniform(90, 180) if peak else uniform(10, 45), 2),
                "o3": round(uniform(20, 95), 2),
                "temperature": round(uniform(15, 32), 1),
                "humidity": self._rng.randint(35, 90),
            },
            "status": "active",
        }


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulation de capteurs IoT TA13 au format JSON Lines.")
    parser.add_argument("--sensors", type=int, default=3, help="Nombre de capteurs (défaut 3)")
    parser.add_argument("--count", type=int, default=0, help="Nombre total de messages, 0 pour un flux continu")
    parser.add_argument("--interval", type=float, default=1.0, help="Secondes entre deux messages, 0 sans pause")
    parser.add_argument("--seed", type=int, help="Graine pour rejouer les mêmes mesures")
    parser.add_argument("--anomaly-rate", type=float, default=0.1, help="Probabilité d'un pic par message (0 à 1)")
    args = parser.parse_args()
    if args.count < 0 or not math.isfinite(args.interval) or args.interval < 0:
        parser.error("Le nombre de messages et l'intervalle doivent être finis et positifs ou nuls")
    try:
        simulator = Simulator(args.sensors, args.seed, args.anomaly_rate)
    except ValueError as exc:
        parser.error(str(exc))

    sent = 0
    try:
        while not args.count or sent < args.count:
            if sent and args.interval:
                time.sleep(args.interval)
            print(encode_event(simulator.next_event()), flush=True)
            sent += 1
    except KeyboardInterrupt:
        pass  # Arrêt manuel du flux continu, sans polluer la sortie JSON.


if __name__ == "__main__":
    main()
