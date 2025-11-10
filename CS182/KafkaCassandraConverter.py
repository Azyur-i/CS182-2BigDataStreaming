# -*- coding: utf-8 -*-

from kafka import KafkaConsumer
from cassandra.cluster import Cluster
from json import loads
import uuid

KAFKA_TOPIC = 'counts'
KAFKA_BOOTSTRAP_SERVERS = ['127.0.0.1:9092']

CASSANDRA_HOSTS = ['127.0.0.1']
KEYSPACE = 'vehiclecounts'
TABLE = 'vehicle_data'

def main():
    cluster = Cluster(CASSANDRA_HOSTS)
    session = cluster.connect(KEYSPACE)

    insert_stmt = session.prepare(f"""
        INSERT INTO {TABLE} (
            sensor_id, timeuuid_id, lgu_code, total,
            car, bus, truck, jeepney, bike, tryke, others
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """)

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset='latest',
        enable_auto_commit=True,
        value_deserializer=lambda x: loads(x.decode('utf-8'))
    )

    print("Kafka to Cassandra pipeline started...")

    for message in consumer:
        msg = message.value

        session.execute(insert_stmt, (
            msg['sensor_id'],
            uuid.UUID(msg['timeuuid_id']),
            msg['lgu_code'],
            msg['total'],
            msg['car'],
            msg['bus'],
            msg['truck'],
            msg['jeepney'],
            msg['bike'],
            msg['tryke'],
            msg['others']
        ))

        print(f"Inserted: {msg['sensor_id']} at {msg['timeuuid_id']}")

if __name__ == "__main__":
    main()
