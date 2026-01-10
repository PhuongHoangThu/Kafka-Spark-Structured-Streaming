from kafka import KafkaConsumer
import json
from datetime import datetime , timezone 
import time


BOOTSTRAP_SERVERS = "localhost:9092"
TOPOC = 'event'

def parse_iso_timestamp(timestamp_str): 
    return datetime.fromisoformat(timestamp_str).replace(tzinfo=timezone.utc) if 'Z' not in timestamp_str else datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))

def main(group_id, auto_set_offset):
    consumer_group = KafkaConsumer(
        TOPOC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        enable_auto_commit=True,
        group_id=group_id,
        auto_offset_reset=auto_set_offset,
        value_deserializer= lambda v: json.loads(v.decode("utf-8")) 
    )
    print(f"Consumer group '{group_id}' started, listening to topic '{TOPOC}' with auto offset reset '{auto_set_offset}'.")
    t0 = time.time()
    count = 0
    lat_sum = 0.0
    for message in consumer_group:
        value = message.value
        event_time = parse_iso_timestamp(value['eventTime'])
        now = datetime.now(timezone.utc)
        lateness = (now - event_time).total_seconds()
        count += 1
        lat_sum += lateness
        if time.time() - t0 >= 5:
            elapsed = time.time() - t0
            tps = count / elapsed
            avg_lat = lat_sum / count
            print(f"[{group_id}] msgs={count}  tps={tps:.2f}/s  avg_latency={avg_lat:.2f}s  last_offset={message.offset}  partition={message.partition}")
            t0 = time.time()
            count = 0
            lat_sum = 0.0
    raise NotImplementedError

if __name__ == '__main__':
    import sys
    group_id = sys.argv[1]
    auto_set_offset = sys.argv[2] if len(sys.argv) > 2 else 'earliest'
    main(group_id, auto_set_offset)


