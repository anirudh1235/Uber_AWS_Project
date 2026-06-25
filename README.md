# 🚀 UBER REAL-TIME DATA ENGINEERING PROJECT — AWS VERSION
### Converted from Azure (Event Hubs + ADLS + ADF) → AWS (MSK + S3 + Glue)

---

## 📁 What Changed vs Original (Azure)

| File | Changed? | What Changed |
|------|----------|--------------|
| `connection.py` | ✅ YES | `azure-eventhub` → `kafka-python` for Amazon MSK |
| `data.py` | ✅ YES | Removed unused `azure.eventhub` import |
| `api.py` | ✅ YES | `send_to_event_hub()` → `send_to_msk()` |
| `Code_Files/ingest.py` | ✅ YES | Azure Event Hubs SASL config → MSK bootstrap config |
| `Code_Files/silver.py` | ❌ NO CHANGE | Pure PySpark — works on AWS Databricks as-is |
| `Code_Files/model.py` | ❌ NO CHANGE | Pure PySpark DLT — works on AWS Databricks as-is |
| `Code_Files/silver_obt.sql` | ❌ NO CHANGE | Pure SQL — works on AWS Databricks as-is |
| `pyproject.toml` | ✅ YES | `azure-eventhub` → `kafka-python` |

---

## 🗺️ Azure → AWS Service Mapping

| Azure | AWS | Purpose |
|-------|-----|---------|
| Azure Event Hubs | **Amazon MSK** (Managed Kafka) | Real-time event streaming |
| ADLS Gen2 | **Amazon S3** | Data Lake (Bronze/Silver/Gold) |
| Azure Data Factory | **AWS Glue** | Bulk data ingestion pipelines |
| Azure Databricks | **Databricks on AWS** | PySpark, Streaming, DLT, Delta Lake |
| Azure Key Vault | **AWS Secrets Manager** | Storing MSK credentials |

---

## ⚙️ Setup Instructions

### STEP 1 — Create S3 Bucket (Data Lake)
```
AWS Console → S3 → Create bucket
Name: uber-data-lake-yourname
Region: eu-north-1

Create these folders inside:
  raw/          ← Bronze layer
  processed/    ← Silver layer  
  curated/      ← Gold layer
  checkpoints/  ← Spark Streaming checkpoints
  bulk/         ← For bulk_rides.json initial load
```

### STEP 2 — Upload Bulk Data to S3
```bash
aws s3 cp Data/bulk_rides.json s3://uber-data-lake-yourname/bulk/
aws s3 cp Data/map_cities.json s3://uber-data-lake-yourname/raw/maps/
aws s3 cp Data/map_vehicle_types.json s3://uber-data-lake-yourname/raw/maps/
aws s3 cp Data/map_vehicle_makes.json s3://uber-data-lake-yourname/raw/maps/
aws s3 cp Data/map_payment_methods.json s3://uber-data-lake-yourname/raw/maps/
aws s3 cp Data/map_ride_statuses.json s3://uber-data-lake-yourname/raw/maps/
aws s3 cp Data/map_cancellation_reasons.json s3://uber-data-lake-yourname/raw/maps/
```

### STEP 3 — Create Amazon MSK Cluster
```
AWS Console → MSK → Create cluster → Quick create
  Name: uber-kafka-cluster
  Kafka version: 3.6.x
  Broker type: kafka.t3.small
  Brokers: 2

After creation:
  → View client information
  → Copy Bootstrap servers (PLAINTEXT)
  → Create topic: uber-ride-events (3 partitions)
```

### STEP 4 — Configure .env File
```bash
cp .env.example .env
# Edit .env and fill in your MSK_BOOTSTRAP_SERVERS
```

### STEP 5 — Install Dependencies & Run Web App
```bash
pip install kafka-python fastapi uvicorn faker python-dotenv
python api.py
# Visit http://localhost:8000 → Click "Book" to send events to MSK
```

### STEP 6 — Set Up Databricks on AWS
```
1. Go to databricks.com → Get Started → Select AWS
2. Create workspace in eu-north-1
3. Create cluster:
   - Name: uber-streaming-cluster
   - Runtime: DBR 15.x
   - Node: m5.xlarge
   - Auto-terminate: 30 min

4. Add Kafka library to cluster:
   Cluster → Libraries → Install → Maven
   Coordinate: org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0

5. Add MSK secrets:
   Databricks → Settings → Secrets → Create scope: uber_project
   Add: msk_bootstrap_servers = <your MSK bootstrap URL>
   Add: kafka_topic = uber-ride-events
```

### STEP 7 — Run Databricks Notebooks (in order)
```
1. Load map tables from S3 to Databricks (create as Delta tables)
2. Load bulk_rides.json from S3 to Databricks (create bulk_rides Delta table)
3. Run Code_Files/ingest.py   → Creates rides_raw streaming table
4. Run Code_Files/silver.py   → Creates stg_rides streaming table
5. Run Code_Files/silver_obt.sql → Creates silver_obt OBT
6. Run Code_Files/model.py    → Creates all Dim tables + Fact table
```

---

## 💰 Cost Saving Tips
- Stop MSK cluster when not using (saves ~$0.21/hr per broker)
- Set Databricks cluster auto-terminate to 30 minutes
- Use t3.small MSK brokers for dev/learning
- S3 and Athena are nearly free for small projects
