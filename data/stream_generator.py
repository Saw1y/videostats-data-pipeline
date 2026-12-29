#!/usr/bin/env python3
"""Простой генератор потока videostats -> Kafka (JSONEachRow)."""
import csv
import gzip
import json
import os
import subprocess
import sys
import time

CSV_PATH = "data/videostats.csv"
TOPIC = "videostats_stream"
KAFKA_CONTAINER = "kafka-kraft-single"
FIELDS = ["videostatsid", "ytvideoid", "views", "comments", "likes", "dislikes", "timestamp"]


def start_producer():
    """Запускаем консольный продюсер Kafka и пишем ему JSON-строки в stdin."""
    cmd = [
        "docker", "exec", "-i", KAFKA_CONTAINER,
        "/opt/kafka/bin/kafka-console-producer.sh",
        "--bootstrap-server", "kafka:9092",
        "--topic", TOPIC,
        "--producer-property",
        "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner",
    ]
    return subprocess.Popen(cmd, stdin=subprocess.PIPE, text=True)


def make_business_error(msg, seq):
    """Каждое 10-е сообщение (кроме кратных 25) портим бизнес-ошибкой."""
    variant = (seq // 10) % 4
    if variant == 0:
        msg["views"] = "-100"                     # bad_views
    elif variant == 1:
        msg["timestamp"] = "not-a-date"           # bad_timestamp
    elif variant == 2:
        msg.update(views="100", comments="10", likes="90", dislikes="50")   # engagement_gt_views
    else:
        msg.update(views="100", comments="999999", likes="0", dislikes="0") # comments_gt_views
    return msg


def main():
    limit = int(sys.argv[1]) if len(sys.argv) > 1 else 0        # 0 = все строки
    sleep_sec = float(sys.argv[2]) if len(sys.argv) > 2 else 0.0
    proc = start_producer()
    sent = valid = biz_err = broken = 0
    t0 = time.time()

    if os.path.exists(CSV_PATH):
        csv_file = open(CSV_PATH, encoding="utf-8", newline="")
    else:
        csv_file = gzip.open(CSV_PATH + ".gz", "rt", encoding="utf-8", newline="")

    with csv_file as f:
        for seq, row in enumerate(csv.DictReader(f), start=1):
            if limit and sent >= limit:
                break
            msg = {k: str(row[k]) for k in FIELDS}

            if seq % 25 == 0:                       # каждое 25-е — битый JSON
                line = '{"broken_json_payload": 12345'
                broken += 1
            elif seq % 10 == 0:                     # каждое 10-е — бизнес-ошибка
                line = json.dumps(make_business_error(msg, seq), ensure_ascii=False)
                biz_err += 1
            else:
                line = json.dumps(msg, ensure_ascii=False)
                valid += 1

            proc.stdin.write(line + "\n")
            proc.stdin.flush()
            sent += 1
            if sleep_sec:
                time.sleep(sleep_sec)
            if sent % 1000 == 0:
                print(f"sent={sent} valid={valid} biz_err={biz_err} broken={broken}")

    proc.stdin.close()
    proc.wait()
    print(f"DONE: sent={sent} valid={valid} biz_err={biz_err} broken={broken} elapsed={time.time()-t0:.1f}s")


if __name__ == "__main__":
    main()
