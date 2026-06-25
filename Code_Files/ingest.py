# ✅ AWS CHANGE: Replaced Azure Event Hubs Kafka connection config with Amazon MSK config
# This runs inside Databricks on AWS as a Spark Declarative Pipeline (DLT)

from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *


# ✅ AWS CHANGE: Get MSK Bootstrap Servers from Databricks secret scope
# In Azure it was: EH_NAMESPACE + EH_NAME + EH_CONN_STR (SASL with Azure creds)
# In AWS it is:    Just the MSK Bootstrap Server URL (no complex JAAS config needed)
#
# How to set this up in Databricks:
#   1. Databricks → Settings → Secrets → Create scope: "uber_project"
#   2. Add secret key: "msk_bootstrap_servers"
#      Value: "b-1.yourcluster.abc.kafka.eu-north-1.amazonaws.com:9092,b-2...."
#   3. Add secret key: "kafka_topic"
#      Value: "uber-ride-events"

MSK_BOOTSTRAP_SERVERS = spark.conf.get("msk_bootstrap_servers")  # ✅ replaces EH_NAMESPACE + EH_CONN_STR
KAFKA_TOPIC = spark.conf.get("kafka_topic", "uber-ride-events")   # ✅ replaces EH_NAME


# ✅ AWS CHANGE: MSK Kafka options replace Azure Event Hubs Kafka options
# 
# AZURE had (Event Hubs required complex SASL_SSL + JAAS config):
#   "kafka.bootstrap.servers"  : f"{EH_NAMESPACE}.servicebus.windows.net:9093"
#   "kafka.sasl.mechanism"     : "PLAIN"
#   "kafka.security.protocol"  : "SASL_SSL"
#   "kafka.sasl.jaas.config"   : f"... username=\"$ConnectionString\" password=\"{EH_CONN_STR}\";"
#
# AWS MSK with PLAINTEXT (within VPC - simplest for dev):
KAFKA_OPTIONS = {
    "kafka.bootstrap.servers" : MSK_BOOTSTRAP_SERVERS,    # ✅ direct MSK endpoint, no namespace tricks
    "subscribe"               : KAFKA_TOPIC,
    "startingOffsets"         : "earliest",
    "maxOffsetsPerTrigger"    : 10000,
    "failOnDataLoss"          : "true",
    # ✅ No SASL/SSL config needed for PLAINTEXT MSK within VPC
    #
    # ---- If your MSK cluster uses SASL/SCRAM, uncomment below ----
    # "kafka.security.protocol"           : "SASL_SSL",
    # "kafka.sasl.mechanism"              : "SCRAM-SHA-512",
    # "kafka.sasl.jaas.config"            : (
    #     "kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule required "
    #     f"username=\"{spark.conf.get('msk_username')}\" "
    #     f"password=\"{spark.conf.get('msk_password')}\";"
    # ),
    #
    # ---- If your MSK uses IAM auth, uncomment below ----
    # "kafka.security.protocol"           : "SASL_SSL",
    # "kafka.sasl.mechanism"              : "AWS_MSK_IAM",
    # "kafka.sasl.jaas.config"            : "software.amazon.msk.auth.iam.IAMLoginModule required;",
    # "kafka.sasl.client.callback.handler.class" : "software.amazon.msk.auth.iam.IAMClientCallbackHandler",
}


# ✅ NO CHANGE NEEDED: The DLT pipeline logic is identical to the Azure version
@dp.table
def rides_raw():
    df = spark.readStream.format("kafka") \
                .options(**KAFKA_OPTIONS) \
                .load()

    # Converting Values to string — same as original
    df = df.withColumn("rides", col("value").cast("string"))

    return df
