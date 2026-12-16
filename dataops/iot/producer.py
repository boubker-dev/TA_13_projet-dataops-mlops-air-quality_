"""KAN-8/9. Producteur de mesures IoT et contrôle de la livraison réelle."""
import argparse
from collections import deque
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import statistics
import sys
import time
import uuid

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

from .simulator import Simulator, encode_event, validate_event
from .topics import config, DEFAULT_BROKER

RAW = "raw_data"


def publisher(broker, timeout):
    return Producer({**config(broker), "enable.idempotence": True, "acks": "all",
                     "allow.auto.create.topics": False, "linger.ms": 0,
                     "message.timeout.ms": timeout * 1000})


def send_one(producer, event, timeout=10):
    """Attendre l'accusé Kafka. Ne jamais réémettre manuellement après une erreur."""
    value = encode_event(event).encode("utf-8")
    key = event["sensor_id"].encode("utf-8")
    result = []
    started = time.perf_counter()
    producer.produce(RAW, value=value, key=key,
                     on_delivery=lambda err, msg: result.append((err, msg)))
    if producer.flush(timeout + 1) or not result:
        raise TimeoutError("Livraison non confirmée dans le délai.")
    error, msg = result[0]
    if error is not None:
        raise KafkaException(error)
    elapsed = 1000 * (time.perf_counter() - started)
    return {"partition": msg.partition(), "offset": msg.offset(),
            "sensor_id": event["sensor_id"], "sha256": hashlib.sha256(value).hexdigest(),
            "ack_ms": round(elapsed, 4)}


def verify(broker, receipts, timeout=30):
    """Relire les offsets de ce lot sans modifier ceux des autres consommateurs."""
    if not receipts:
        raise ValueError("Aucun accusé à vérifier.")
    expected = {(r["partition"], r["offset"]): r for r in receipts}
    if len(expected) != len(receipts):
        raise ValueError("Accusés dupliqués.")
    starts = {}
    for part, offset in expected:
        starts[part] = min(starts.get(part, offset), offset)
    reader = Consumer({**config(broker), "group.id": "ta13-verify-" + str(uuid.uuid4()),
                       "enable.auto.commit": False, "allow.auto.create.topics": False,
                       "auto.offset.reset": "error"})
    try:
        reader.assign([TopicPartition(RAW, p, start) for p, start in starts.items()])
        deadline = time.monotonic() + timeout
        while expected and time.monotonic() < deadline:
            msg = reader.poll(0.5)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            ref = expected.pop((msg.partition(), msg.offset()), None)
            if ref is None:
                continue  # Des capteurs externes peuvent produire en parallèle.
            if (msg.key() != ref["sensor_id"].encode("utf-8") or msg.value() is None
                    or hashlib.sha256(msg.value()).hexdigest() != ref["sha256"]):
                raise ValueError("Clé ou contenu différent à la relecture.")
            validate_event(json.loads(msg.value()))
        if expected:
            raise TimeoutError(f"{len(expected)} message(s) non retrouvés.")
        return len(receipts)
    finally:
        reader.close()


def metrics(acks, elapsed, errors):
    times = sorted(r["ack_ms"] for r in acks)
    return {"acknowledged": len(times), "publication_errors": errors,
            "elapsed_s": round(elapsed, 5),
            "messages_per_s": round(len(times) / elapsed, 2) if elapsed else None,
            "mean_ack_ms": round(statistics.mean(times), 3) if times else None,
            "p95_ack_ms": round(times[math.ceil(0.95 * len(times)) - 1], 3) if times else None}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--bootstrap", default=DEFAULT_BROKER)
    cli.add_argument("--count", type=int, default=0, help="0 pour un flux continu")
    cli.add_argument("--sensors", type=int, default=3)
    cli.add_argument("--interval", type=float, default=1, help="pause entre deux envois (s)")
    cli.add_argument("--seed", type=int)
    cli.add_argument("--anomaly-rate", type=float, default=0.1)
    cli.add_argument("--timeout", type=int, default=10)
    cli.add_argument("--verify", action="store_true", help="relire le lot fini par offset")
    cli.add_argument("--proof", type=Path, help="nouveau fichier JSON de résultats et d'accusés")
    cli.add_argument("--replay-check", type=Path, help="relire un lot existant, sans rien envoyer")
    args = cli.parse_args()
    if args.count < 0 or not math.isfinite(args.interval) or args.interval < 0 or not 1 <= args.timeout <= 120:
        cli.error("Durée ou nombre de messages invalide.")
    if (args.verify or args.proof) and not args.count:
        cli.error("Indiquer un --count positif pour le contrôle ou la preuve.")
    if args.proof and args.proof.exists():
        cli.error("La preuve existe déjà, choisir un autre chemin.")
    if args.replay_check:
        data = json.loads(args.replay_check.read_text(encoding="utf-8"))
        if (data["topic"] != RAW or data["ok"] is not True or data["publication_errors"]
                or not (0 < data["count"] == data["acknowledged"] == len(data["receipts"]))):
            cli.error("Lot incomplet ou topic incorrect.")
        print(json.dumps({"topic": RAW, "verified": verify(args.bootstrap, data["receipts"])}))
        return 0
    sim = Simulator(args.sensors, args.seed, args.anomaly_rate)
    prod = publisher(args.bootstrap, args.timeout)
    # En mode continu, seul le dernier millier d'accusés est gardé en mémoire.
    receipts = deque(maxlen=None if args.count else 1000)
    stats = {"topic": RAW, "timestamp_utc": datetime.now(timezone.utc).isoformat(),
             "count": args.count, "sensors": args.sensors, "interval_s": args.interval,
             "seed": args.seed, "anomaly_rate": args.anomaly_rate}
    sent = errors = 0
    start = time.perf_counter()
    try:
        while not args.count or sent < args.count:
            if sent and args.interval:
                time.sleep(args.interval)
            rec = send_one(prod, sim.next_event(), args.timeout)
            receipts.append(rec)
            sent += 1
            if not args.count and (sent <= 3 or sent % 100 == 0):
                print(f"{sent} confirmé(s) · partition {rec['partition']} · offset {rec['offset']}",
                      file=sys.stderr, flush=True)
    except KeyboardInterrupt:
        stats["interrupted"] = True
    except (BufferError, KafkaException, TimeoutError, ValueError) as exc:
        errors = 1
        stats["error"] = str(exc)
    elapsed = time.perf_counter() - start
    stats.update(metrics(receipts, elapsed, errors) if args.count else
                 {"acknowledged": sent, "publication_errors": errors})
    stats["ok"] = not errors and (not args.count or sent == args.count)
    if args.verify and stats["ok"]:
        try:
            stats["verified"] = verify(args.bootstrap, receipts)
        except (KafkaException, TimeoutError, ValueError) as exc:
            stats.update(ok=False, verification_error=str(exc))
    print(json.dumps(stats, indent=2, ensure_ascii=False))
    if args.proof:
        args.proof.parent.mkdir(exist_ok=True, parents=True)
        with args.proof.open("x", encoding="utf-8") as f:
            json.dump({**stats, "receipts": list(receipts)}, f, indent=2)
    return 0 if stats["ok"] else 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (ValueError, KeyError, KafkaException, TimeoutError, OSError) as exc:
        sys.exit(f"Échec du contrôle : {exc}")
