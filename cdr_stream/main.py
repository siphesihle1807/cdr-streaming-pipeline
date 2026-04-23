from confluent_kafka import Producer
import paramiko
import csv
import os
import logging
from paramiko import SSHClient
from datetime import datetime, timedelta
from scylla import Session

# Sets up the logging.
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Redpanda Kafka configuration
# KAFKA_BROKER = 'redpanda-0:9092'  # Updated Redpanda broker address for Docker Compose
# KAFKA_TOPIC = 'cdr-data'  # Kafka topic name

# SFTP Configuration
SFTP_HOSTNAME = "sftp"  # Use the service name for Docker container
SFTP_PORT = 22
SFTP_USERNAME = "cdr_data"
SFTP_PASSWORD = "password"

# Kafka Producer Initialization
# producer = Producer({'bootstrap.servers': KAFKA_BROKER})

# Redpanda configuration
REDPANDA_BOOTSTRAP_SERVERS = 'localhost:9092'
REDPANDA_CDR_TOPIC = 'cdr_data_topic'
REDPANDA_CRM_CDC_TOPIC = 'crm_cdc_topic'


# function that downloads a file from sftp
def download_file_from_sftp(remote_file, local_file):
    logger.info(f"Attempting to download file {remote_file} from SFTP server.")
    ssh = SSHClient()
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    # for successful download
    try:
        ssh.connect(hostname=SFTP_HOSTNAME, port=SFTP_PORT, username=SFTP_USERNAME, password=SFTP_PASSWORD)
        sftp = ssh.open_sftp()
        sftp.get(remote_file, local_file)
        logger.info(f" {remote_file} successfully downloaded into {local_file}.")
    except Exception as e:
        logger.error(f"Failed to download file from SFTP because : {e}")
        raise
    finally:
        sftp.close() if 'sftp' in locals() else None
        ssh.close()


# function that streams the record to Redpanda
def sends_to_redpanda(records, topic):
    logger.info(f"Sending {len(records)} to Redpanda topic {topic}.")
    conf = {'boostrap.servers': REDPANDA_BOOTSTRAP_SERVERS}
    producer = Producer(conf)

    for record in records:
        try:
            producer.produce(topic, key=str(record.get('msisdn', record.get('id'))), value=str(record))
            logger.debug(f"Record sent: {record}")
        except Exception as e:
            logger.error(f"Experienced an error: {e} while sending to Redpanda.")
        producer.flush()
        logging.info("Finished sending files to Redpanda.")


# TBD 1 - CDR to Redpanda
def process_cdr_to_redpanda(remote_cdr_file):
    local_file = 'temp_cdr.csv'
    try:
        logger.info(f"Processing CDR file  {remote_cdr_file}.")
        download_file_from_sftp(remote_cdr_file, local_file)

        with open(local_file, mode='r') as file:
            reader = csv.DictReader(file)
            records = list(reader)
            logger.debug(f"Read {len(records)} records from CSV.")
            sends_to_redpanda(records, REDPANDA_CDR_TOPIC)

        logger.info(f"Successfully processed and sent CDR data to Redpanda.")\
    
    except Exception as e:
        logger.error(f"Error {e} occurred while processing CDR.")
    finally:
        if os.path.exists(local_file):
            os.remove(local_file)
            logger.info(f"Cleaned up temporary file: {local_file}.")


# TBD 2 - CRM CDC to Redpanda
def setup_crm_to_redpanda():
    logger.info(f"CRM CDC to be handled by Debezium.")


# TBD 3 - CDR stream processing
def setup_cdr_streaming():
    logger.info("Setting up CDR Stream Processing.")

    logger.info("Would execute ksqlDB commands for aggregation and cost calculation.")
    """
    CREATE STREAM cdr_with_usages AS
    SELECT 
        msisdn, 
        DATE_TRUNC('day', CAST(event_datetime AS TIMESTAMP)) AS usage_date,
        SUM(CASE WHEN data_type = 'video' THEN up_bytes + down_bytes ELSE 0 END) AS video_bytes,
        -- Add other data types...
        SUM(call_duration_sec) * 0.01666667 AS total_voice_minutes,  -- seconds to minutes
        SUM(up_bytes + down_bytes) AS total_data_bytes
    FROM cdr_data_topic
    GROUP BY msisdn, usage_date
    EMIT CHANGES;

    CREATE STREAM cdr_daily_summary AS
    SELECT 
        msisdn, 
        usage_date,
        video_bytes, -- etc.,
        total_voice_minutes * 1 AS voice_cost,  -- 1 ZAR per minute
        (total_data_bytes / 1073741824) * 49 AS data_cost  -- 49 ZAR per GB
    FROM cdr_with_usages
    EMIT CHANGES;
    """
    logger.info("CDR Stream Processing setup completed.")

# Example usage:
if __name__ == "__main__":
    # TBD 1
    process_cdr_to_redpanda('/path/to/remote_cdr_file.csv')
    
    # TBD 2
    setup_crm_to_redpanda()

    # TBD 3
    setup_cdr_streaming()

