from kafka import KafkaConsumer
import json


BOOTSTRAP_SERVERS = 'bootstrap.servers'
TOPOC = 'event'

def main(group_id, auto_set_offset):
    consumer_group = KafkaConsumer(
        TOPOC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        enable_auto_commit=True,
        group_id=group_id,
        auto_offset_reset=auto_set_offset,
        value_deserializer= lambda v : json.dumps(v).encode('utf-8')
    )
    print(f"Consumer group '{group_id}' started, listening to topic '{TOPOC}' with auto offset reset '{auto_set_offset}'.")
    
    raise NotImplementedError

if __name__ == '__main__':
    import sys
    group_id = sys.argv[1]
    auto_set_offset = sys.argv[2] if len(sys.argv) > 2 else 'earliest'
    main(group_id, auto_set_offset)


