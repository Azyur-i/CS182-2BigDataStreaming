# -*- coding: utf-8 -*-

from kafka import KafkaConsumer
from cassandra.cluster import Cluster
from json import loads

# Kafka settings
KAFKA_TOPIC = 'counts'  # same topic as producers
KAFKA_BOOTSTRAP_SERVERS = ['127.0.0.1:9092']

# Cassandra settings
CASSANDRA_HOSTS = ['127.0.0.1']
KEYSPACE = 'vehicle_data'
TABLE = 'sensor_counts'

def main():
    # Connect to Cassandra
    cluster = Cluster(CASSANDRA_HOSTS)
    session = cluster.connect(KEYSPACE)

    # Prepare insert statement
    insert_stmt = session.prepare(f"""
        INSERT INTO {TABLE} (
            timeuuid_id, lgu_code, sensor_id, date_saved, time_saved,
            total, car, bus, truck, jeepney, bike, tryke, others
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """)

    # Connect to Kafka
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset='latest',
        enable_auto_commit=True,
        value_deserializer=lambda x: loads(x.decode('utf-8'))
    )

    print("Kafka to Cassandra pipeline started...")

    # Fetch messages from Kafka and insert into Cassandra
    for message in consumer:
        msg = message.value

        session.execute(insert_stmt, (
            msg['timeuuid_id'],
            msg['lgu_code'],
            msg['sensor_id'],
            msg['date_saved'],
            msg['time_saved'],
            msg['total'],
            msg['car'],
            msg['bus'],
            msg['truck'],
            msg['jeepney'],
            msg['bike'],
            msg['tryke'],
            msg['others']
        ))

        print(f"Inserted: {msg['sensor_id']} at {msg['time_saved']}")

if __name__ == "__main__":
    main()
