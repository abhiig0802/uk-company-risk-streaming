"""Read the Companies House company stream and send each event to Kafka."""
import json
import os
import sys
import time
from pathlib import Path

import requests
from confluent_kafka import Producer

STREAM_URL = "https://stream.companieshouse.gov.uk/companies"
TOPIC = "company-changes"
STATE_FILE = Path("state/timepoint.json")


def load_timepoint():
    if STATE_FILE.exists():
        return json.loads(STATE_FILE.read_text())["timepoint"]
    return None


def save_timepoint(timepoint):
    STATE_FILE.parent.mkdir(exist_ok=True)
    STATE_FILE.write_text(json.dumps({"timepoint": timepoint}))


def main(max_events=None):
    api_key = os.environ["CH_KEY"]
    producer = Producer({"bootstrap.servers": "localhost:9092", "enable.idempotence": True})
    timepoint = load_timepoint()
    sent = 0
    last_saved = time.monotonic()

    while max_events is None or sent < max_events:
        params = {"timepoint": timepoint} if timepoint else {}
        print(f"Connecting, timepoint {timepoint or 'latest'}")
        try:
            with requests.get(STREAM_URL, auth=(api_key, ""), params=params,
                              stream=True, timeout=(10, 90)) as resp:
                if resp.status_code == 429:
                    print("Rate limited, waiting 60 seconds")
                    time.sleep(60)
                    continue
                if resp.status_code == 416:
                    # saved timepoint is too old, start again from now
                    print("Timepoint no longer available, starting from latest")
                    timepoint = None
                    continue
                resp.raise_for_status()

                for line in resp.iter_lines():
                    if not line:
                        continue  # heartbeat
                    event = json.loads(line)
                    producer.produce(TOPIC, key=event["resource_id"], value=line)
                    producer.poll(0)
                    timepoint = event["event"]["timepoint"]
                    sent += 1

                    if sent % 100 == 0:
                        print(f"{sent:,} events sent")
                    # only save the timepoint once Kafka has the events before it
                    if time.monotonic() - last_saved > 10:
                        producer.flush()
                        save_timepoint(timepoint)
                        last_saved = time.monotonic()
                    if max_events and sent >= max_events:
                        break
        except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError) as err:
            print(f"Connection lost ({type(err).__name__}), retrying in 10 seconds")
            time.sleep(10)

    producer.flush()
    if timepoint:
        save_timepoint(timepoint)
    print(f"Done: {sent:,} events sent, last timepoint {timepoint}")


if __name__ == "__main__":
    try:
        main(int(sys.argv[1]) if len(sys.argv) > 1 else None)
    except KeyboardInterrupt:
        print("Stopped")