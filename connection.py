# ✅ AWS CHANGE: Replaced 'azure-eventhub' SDK with 'kafka-python' for Amazon MSK
# Install: pip install kafka-python python-dotenv faker

import json
import logging
from dotenv import load_dotenv
load_dotenv()
import os

from kafka import KafkaProducer           # ✅ replaces EventHubProducerClient
from kafka.errors import KafkaError

from data import generate_uber_ride_confirmation

# ✅ AWS CHANGE: These now point to your MSK Bootstrap Servers + Topic
# In Azure it was: CONNECTION_STRING + EVENT_HUBNAME
# In AWS it is:    MSK_BOOTSTRAP_SERVERS + KAFKA_TOPIC
#
# How to find MSK_BOOTSTRAP_SERVERS:
#   AWS Console → MSK → Your Cluster → View client information → Copy bootstrap server string
#
# Example .env file:
#   MSK_BOOTSTRAP_SERVERS=b-1.yourcluster.abc123.c3.kafka.eu-north-1.amazonaws.com:9092,b-2....
#   KAFKA_TOPIC=uber-ride-events

MSK_BOOTSTRAP_SERVERS = os.getenv("MSK_BOOTSTRAP_SERVERS")   # ✅ replaces CONNECTION_STRING
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "uber-ride-events")    # ✅ replaces EVENT_HUBNAME


def send_to_msk(ride_data=None):
    """
    ✅ AWS version of send_to_event_hub()
    Sends a single ride event to Amazon MSK (Kafka topic).
    
    Azure had:  EventHubProducerClient → create_batch() → add() → send_batch()
    AWS has:    KafkaProducer          → send()                  → flush()
    """
    try:
        # ✅ AWS CHANGE: KafkaProducer replaces EventHubProducerClient
        # For MSK with PLAINTEXT (within VPC, simplest for dev):
        producer = KafkaProducer(
            bootstrap_servers=MSK_BOOTSTRAP_SERVERS.split(","),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            # ---- If your MSK cluster uses SASL/SCRAM auth, uncomment below ----
            # security_protocol="SASL_SSL",
            # sasl_mechanism="SCRAM-SHA-512",
            # sasl_plain_username=os.getenv("MSK_USERNAME"),
            # sasl_plain_password=os.getenv("MSK_PASSWORD"),
            # ssl_cafile="./AmazonRootCA1.pem",   # download from AWS
        )

        # ✅ AWS CHANGE: producer.send() replaces event_batch pattern
        future = producer.send(KAFKA_TOPIC, value=ride_data)

        # Block until message is sent (or raise exception)
        record_metadata = future.get(timeout=10)

        producer.flush()
        producer.close()

        print(f"✅ Sent to MSK | Topic: {record_metadata.topic} | Partition: {record_metadata.partition} | Offset: {record_metadata.offset}")
        return "Successfully sent to MSK"

    except KafkaError as e:
        print(f"❌ Kafka error sending to MSK: {str(e)}")
        return False
    except Exception as e:
        print(f"❌ Error sending data to MSK: {str(e)}")
        return False


if __name__ == "__main__":

    print("=" * 80)
    print("SINGLE RIDE CONFIRMATION")
    print("=" * 80)
    ride = generate_uber_ride_confirmation()
    print(json.dumps(ride, indent=2))

    print("\n" + "=" * 80)
    print("SENDING SINGLE RIDE TO MSK (Amazon Managed Kafka)")
    result = send_to_msk(ride)
    print(f"Single ride sent to MSK: {result}")
