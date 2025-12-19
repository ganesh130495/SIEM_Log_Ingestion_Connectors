import os
import json
import boto3
from kafka import KafkaConsumer
import requests
import time

# ---------------- CONFIG ----------------

BOOTSTRAP_SERVERS = [
    "<<<kafka-1.virginia.kafka:9094>>>",     #Update your Kafka Server
    "<<<kafka-2.virginia.kafka:9094>>>"
]

TOPIC = "<<<YOUR_TOPIC_NAME>>>"               #Update your Kafka Topic Name
GROUP_ID = "<<Consumer_Group_Name>>"                #Update your consumer group name

KAFKA_USERNAME = "<<<KAFKA_USERNAME>>>"         #Update your Kafka Username
KAFKA_PASSWORD = "<<<KAFKA_PASSWORD>>>"         #Update your Kafka Password

HTTP_URL = "<<HTTP Endpoint URL>>"    #Update your HTTP Endpoint URL
HTTP_API_KEY = "<<<HTTP_COLLECTOR_TOKEN>>>"                                            #Update your HTTP Key

HEADERS = {
    "Authorization": HTTP_API_KEY,
    "Content-Type": "application/json"   # change to text/plain if using RAW collector
}

# --------------- KAFKA CONSUMER ----------------

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id=GROUP_ID,

    security_protocol="SASL_PLAINTEXT",       #Update your security_protocol, must be in any one of the following option PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL
    sasl_mechanism="SCRAM-SHA-512",           #Update your sasl_mechanism, must be in any one of the following option PLAIN,SCRAM-SHA-256,SCRAM-SHA-512
    #ssl_cafile="/path/to/ca.pem"             #Required If TLS (SASL_SSL) is enabled at the Kafka cluster level.
    sasl_plain_username=KAFKA_USERNAME,      
    sasl_plain_password=KAFKA_PASSWORD,       

    enable_auto_commit=False,   # ✅ MANUAL COMMIT = NO LOG LOSS
    auto_offset_reset="earliest",

    value_deserializer=lambda m: m.decode("utf-8", errors="replace")
)

# --------------- HTTP POST WITH RETRY ----------------

def post_to_http(payload_lines):
    body = "\n".join(payload_lines) + "\n"

    while True:
        try:
            r = requests.post(
                HTTP_URL,
                headers=HEADERS,
                data=body,
                timeout=15
            )

            print("HTTP:", r.status_code)

            if 200 <= r.status_code < 300:
                return
            else:
                print("Retrying in 5s... Response:", r.text[:200])

        except Exception as e:
            print("HTTP Exception:", e)

        time.sleep(5)

# --------------- MAIN LOOP ----------------

BATCH = []
BATCH_SIZE = 50

print("✅ Kafka → HTTP forwarder started")

for msg in consumer:

    try:
        data = msg.value

        # If your topic contains JSON (most likely)
        json_obj = json.loads(data)
        BATCH.append(json.dumps(json_obj))

        # If your topic is RAW TEXT instead, use this instead:
        # BATCH.append(data)

        if len(BATCH) >= BATCH_SIZE:
            post_to_http(BATCH)
            consumer.commit()   # ✅ OFFSET COMMIT ONLY AFTER HTTP SUCCESS
            print("✅ Batch committed to Kafka")
            BATCH = []

    except Exception as e:
        print("Processing error:", e)
