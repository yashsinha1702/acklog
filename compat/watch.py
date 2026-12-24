"""Prints every message in a topic, from the first one, and then keeps
waiting for new ones. Stop it with Ctrl+C.

Run it in one terminal and send messages from another, for example with
"node produce.mjs", to watch them arrive.

    python watch.py orders
    python watch.py orders 127.0.0.1:9093    another address, or several with commas in between
"""
import sys

from kafka import KafkaConsumer, TopicPartition

if len(sys.argv) < 2:
    sys.exit(__doc__)
topic = sys.argv[1]
address = sys.argv[2] if len(sys.argv) > 2 else "127.0.0.1:9092"

consumer = KafkaConsumer(bootstrap_servers=address, client_id="watch", group_id=None)
partitions = consumer.partitions_for_topic(topic)
if not partitions:
    sys.exit(f"the broker has no topic called {topic}")

# Read every partition of the topic directly, from its first message.
assigned = [TopicPartition(topic, partition) for partition in sorted(partitions)]
consumer.assign(assigned)
consumer.seek_to_beginning(*assigned)

print(f"watching {topic} on {address}, partitions: {sorted(partitions)}")
try:
    for message in consumer:
        print(f"partition {message.partition}  offset {message.offset}  key={message.key}  value={message.value}")
except KeyboardInterrupt:
    pass
