import os
import json
import boto3
from kafka import KafkaConsumer
import requests
import time

# ---------------- CONFIG ----------------

#Ensure the required secrets are stored in the AWS Secrets Manager and that the correct secret names are referenced in the environment file.
#Ensure the environment file is created and populated with the necessary values for the script to read from.

BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"].split(",")   
TOPIC = os.environ["KAFKA_TOPIC"]
GROUP_ID = os.environ.get("KAFKA_GROUP_ID", "<Kafka Consumer Name>")   #Update your consumer group

AWS_REGION = os.environ.get("AWS_REGION", "<Your AWS Region>")    #Update your AWS region
KAFKA_SECRET_ID = os.environ["KAFKA_SECRET_ID"]
HTTP_SECRET_ID = os.environ["HTTP_SECRET_ID"]

session = boto3.session.Session(region_name=AWS_REGION)
secrets_client = session.client("secretsmanager")

def get_secret_json(secret_id):
    resp = secrets_client.get_secret_value(SecretId=secret_id)
    # Secrets Manager stores either SecretString or SecretBinary
    secret_str = resp.get("SecretString")
    if not secret_str:
        raise RuntimeError(f"No SecretString for secret {secret_id}")
    return json.loads(secret_str)


kafka_secret = get_secret_json(KAFKA_SECRET_ID)
http_secret = get_secret_json(HTTP_SECRET_ID)

KAFKA_USERNAME = kafka_secret["username"]
KAFKA_PASSWORD = kafka_secret["password"]

HTTP_URL = http_secret["url"]
HTTP_API_KEY = http_secret["api_key"]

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
    sasl_mechanism="PLAIN",                   #Update your sasl_mechanism, must be in any one of the following option PLAIN,SCRAM-SHA-256,SCRAM-SHA-512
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
