"""Prints the messages in one of the broker's log files, using kafka-python's
own decoder. If a real client's decoder can read the file, the broker stored
the messages the way Kafka clients expect.

    python read_log.py ../data/orders-U0y8XYjNSeSI0zgHnZabaA/0.log

The folder of a topic is named after the topic and its ID.
"""
import sys

from kafka.record import MemoryRecords

if len(sys.argv) != 2:
    sys.exit(__doc__)

with open(sys.argv[1], "rb") as file:
    content = file.read()

count = 0
records = MemoryRecords(content)
while records.has_next():
    for record in records.next_batch():
        print(f"offset {record.offset}  key={record.key}  value={record.value}  headers={record.headers}")
        count += 1
print(f"{count} messages in {len(content)} bytes")
