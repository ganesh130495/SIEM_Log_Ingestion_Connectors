# This repository documents the **end-to-end setup, configuration, and operations** for ingesting **Events from a Kafka topic into SIEM using HTTP ingestion**.

The solution is designed to be:
- ✅ Secure (no secrets on disk)
- ✅ Resilient (auto-resume on crash/reboot)
- ✅ Lossless (at-least-once delivery)
- ✅ Fully automated using `systemd`

---

## Setup Options

Option 1: `kafka_script_withSM.py`

This script does not contain hardcoded credentials, making it a more secure setup.
Even if the host machine is compromised, sensitive credentials are not exposed in the script.

Option 2: `kafka_script_withoutSM.py`

This script includes hardcoded credentials, which makes it less secure.
If the host machine is compromised, the credentials can be easily accessed from the script.

---

## 📌 Prerequisites

Before starting the setup, ensure the following are in place:

1. **EC2 Instance**
 
2. **Software Dependencies Installed**
   - Python 3
   - Python libraries:
     - `kafka-python`
     - `boto3`                                   *(Applicable only for `kafka_script_withSM.py` script)*
     - `requests`
     - `json`, `time` (standard libraries)

3. **Secrets in AWS Secrets Manager**            *(Applicable only for `kafka_script_withSM.py` script)*
4. **IAM Policy for Secrets Access**             *(Applicable only for `kafka_script_withSM.py` script)*                                       
   
5. **Network Connectivity (VPC Peering) between Kafka producer & Consumer**

---

## ⚙️ Optional - Production-Ready setup in Linux Server for Persistent

---

### 1. Create the Kafka → HTTP Python Script

```bash
sudo mkdir -p /opt/kafka-HTTP-bridge
cd /opt/kafka-HTTP-bridge
sudo vi kafka_to_http.py                           
````

* Press `i` to enter insert mode
* Paste the `kafka_script_withSM.py` code from the **main repository**
* Press `ESC`, then type `:wq` to save and exit

Set execute permissions:

```bash
sudo chmod 755 /opt/kafka-HTTP-bridge/kafka_to_http.py
```

---

### 2. Create a Dedicated Restricted User

For security best practices:

```bash
sudo useradd -r -s /sbin/nologin kafka_http || true
sudo chown -R kafka_http:kafka_http /opt/kafka-http-bridge
```

---

### 3. Create the Environment Configuration File           *(Applicable only for `kafka_script_withSM.py` script)*

This file stores **non-secret configuration only**.
Secrets are fetched securely from AWS Secrets Manager at runtime.

```bash
sudo mkdir -p /etc/kafka-http
sudo vi /etc/kafka-http/bridge.env
```

Use the `bridge.env` template from the main repository and update values.


---

### 4. Lock Down Environment File Permissions

```bash
sudo chmod 600 /etc/kafka-http/bridge.env
sudo chown kafka_http:kafka_http /etc/kafka-http/bridge.env
```

---

### 5. Create the systemd Service

```bash
sudo vi /etc/systemd/system/kafka-http-bridge.service
```

Paste the `kafka-http-bridge.service` file from the main branch.

---

### 6. Configure Journald Log Rotation (Disk Protection)

Edit journald configuration:

```bash
sudo vi /etc/systemd/journald.conf
```

Add or uncomment the following:

```ini
SystemMaxUse=1G
SystemKeepFree=1G
SystemMaxFileSize=100M
RuntimeMaxUse=200M
```

Restart journald:

```bash
sudo systemctl restart systemd-journald
```

---

### 7. Enable and Start the Service

```bash
sudo systemctl daemon-reload
sudo systemctl enable kafka-http-bridge.service
sudo systemctl start kafka-http-bridge.service
```

---

## 🛠️ Troubleshooting

---

### 1. Check Service Status

```bash
sudo systemctl status kafka-http-bridge.service
```

---

### 2. Restart / Enable the Service

```bash
sudo systemctl enable kafka-http-bridge.service
sudo systemctl start kafka-http-bridge.service
sudo systemctl stop kafka-http-bridge.service
```

---

### 3. View Service Logs

```bash
sudo journalctl -u kafka-http-bridge.service -f
sudo journalctl -u kafka-http-bridge.service --since "1 hour ago"
```

---

### 4. Manually Validate Kafka Topic Access (kcat)

Make sure `kcat` is installed.

```bash
./kcat \
  -b "<BootstrapServer>:<port>" \
  -t "<Kafka_Topic_Name>" \
  -C -c 20 -o -20 \
  -X security.protocol=sasl_plaintext \
  -X sasl.mechanisms=PLAIN \
  -X sasl.username="<username>" \
  -X sasl.password="<password>" \
  > sample_from_topic.log
```

---

### 5. Journald Disk Usage Monitoring

```bash
sudo journalctl --disk-usage
sudo journalctl --vacuum-time=7d     # Keep only last 7 days
sudo journalctl --vacuum-size=500M   # Keep only 500MB of logs
```

---

## ❓ FAQ

---

### 1. What happens if the consumer crashes or is manually stopped?

* The script resumes from the **last committed Kafka offset**, not from the last processed message.
* Because `enable_auto_commit=False` is used:

  * Offsets are committed **only after successful HTTP POST to SIEM**
  * If the script crashes before committing:

    * Kafka will resend those messages on restart
* ✅ **No data loss**
* ⚠️ **Possible duplicates in rare failure scenarios (expected for SIEM pipelines)**

---

### 2. Where are Kafka offsets stored?

* Offsets are stored by **Kafka itself**, not by the script
* They are stored in Kafka’s internal topic:

  ```
  __consumer_offsets
  ```
* This allows automatic resume after:

  * Reboots
  * Crashes
  * Network failures
  * Script restarts

---

### 3. How long are offsets retained and how far back can the consumer read?

* Offset retention is controlled by Kafka broker configuration:

  ```
  offsets.retention.minutes
  ```
* Default is typically **7 days**
* If the offset expires:

  * The consumer may start from the **earliest available message**
* Maximum historical replay depends entirely on:

  * **Kafka topic retention configuration**

---

### 4. Why is the Group ID explicitly defined in the script?

The Group ID is defined as:

```python
GROUP_ID = os.environ.get("KAFKA_GROUP_ID", "<Consumer_Group_Name>")
```

This ensures:

* ✅ Stable consumer identity
* ✅ Safe override through environment variables
* ✅ Prevents accidental full-topic replay
* ✅ Protects against misconfiguration during deployments

---

## ✅ Summary

This solution provides a **secure, fault-tolerant, production-ready pipeline** for ingesting events from Kafka into SIEM with:

* Zero data loss guarantees
* Secure secret handling via AWS Secrets Manager
* Persistent background execution via `systemd`
* Automated recovery and resumability
* Full operational transparency through journald

---
