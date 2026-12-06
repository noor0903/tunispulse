"""Accès à Kafka pour le dashboard (lecture des derniers messages, envoi de commandes)."""
import json
import time

from kafka import KafkaConsumer, KafkaProducer, TopicPartition

BOOTSTRAP = "localhost:29092"


def last_messages(topic, n=300):
    """Retourne les n derniers messages d'un topic Kafka (liste de dictionnaires),
    classés par ordre d'arrivée : le plus récent est en dernier."""
    consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP, enable_auto_commit=False,
                             value_deserializer=lambda b: json.loads(b.decode("utf-8")))
    try:
        parts = [TopicPartition(topic, p) for p in (consumer.partitions_for_topic(topic) or [])]
        if not parts:
            return []
        consumer.assign(parts)
        ends = consumer.end_offsets(parts)
        begins = consumer.beginning_offsets(parts)
        per_part = max(n // len(parts), 1)
        for tp in parts:
            consumer.seek(tp, max(begins[tp], ends[tp] - per_part))
        records = []
        deadline = time.time() + 5                      # sécurité : on n'attend jamais plus de 5 s
        while time.time() < deadline and any(consumer.position(tp) < ends[tp] for tp in parts):
            for msgs in consumer.poll(timeout_ms=500).values():
                records.extend((m.timestamp, m.value) for m in msgs)
        records.sort(key=lambda r: r[0])                # ordre d'arrivée dans Kafka
        return [v for _, v in records][-n:]
    finally:
        consumer.close()


def send_control(command):
    """Envoie une commande JSON dans le topic « control »."""
    producer = KafkaProducer(bootstrap_servers=BOOTSTRAP,
                             value_serializer=lambda v: json.dumps(v).encode("utf-8"))
    producer.send("control", command)
    producer.flush()
    producer.close()


def topic_stats(topics):
    """Pour chaque topic : nombre de messages conservés et heure (réelle) du dernier message."""
    consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP, enable_auto_commit=False)
    stats = {}
    try:
        for topic in topics:
            parts = [TopicPartition(topic, p) for p in (consumer.partitions_for_topic(topic) or [])]
            if not parts:
                stats[topic] = {"messages": 0, "last": None}
                continue
            ends = consumer.end_offsets(parts)
            begins = consumer.beginning_offsets(parts)
            last = None
            for tp in parts:
                if ends[tp] > begins[tp]:
                    consumer.assign([tp])
                    consumer.seek(tp, ends[tp] - 1)
                    for records in consumer.poll(timeout_ms=800, max_records=1).values():
                        for m in records:
                            last = max(last or 0, m.timestamp / 1000.0)
            stats[topic] = {"messages": int(sum(ends[tp] - begins[tp] for tp in parts)), "last": last}
    finally:
        consumer.close()
    return stats