"""
Imports the necessary libraries for random number generation, error handling,
datetime manipulation and kafka integration
    - rnd_mrv : random library for generating random numbers for MRVZAR
    - rnd_wak : random library for generating random numbers for WAKMRV
    - json : responsible for handling JSON data
    - KafkaProducer : kafka producer for sending messages to Kafka topics
    - KafkaAdminClient : for managing Kafka topics
    - NewTopic : for creating a new Kafka topic
    - KafkaError : Exception handling for Kafka errors
    - for network-related functions

"""
import random as rnd_mrv
import random as rnd_wak
import json
from datetime import datetime, timedelta
import time
from kafka import KafkaProducer
from kafka import KafkaAdminClient
from kafka.admin import NewTopic
from kafka.errors import KafkaError
import socket
from pathlib import PosixPath

#Sets up the logging configuration
import logging
logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',datefmt='%Y-%m-%d %H:%M:%S ')
logging.getLogger('kafka').setLevel(level=logging.ERROR)

import os
environment = 'dev' if os.getenv('USER', '') != '' else 'prod'

# Configures Kafka settings based on the environment
if environment == 'dev':
    KAFKA_SERVERS=['localhost:19092','localhost:29092','localhost:39092','localhost:49092','localhost:59092']
    # Topic name for development environment
    TOPIC_NAME = 'tick-data-dev'

#kafka in production
else:
    KAFKA_SERVERS=['redpanda-0:9092','redpanda-1:9092','redpanda-2:9092']
    #topic name for production environment
    TOPIC_NAME = 'tick-data'

if environment == 'dev':
    # Total seconds to simulate (2 days) in production
    TOTAL_SECONDS=86400*2
    TICK_COUNT=TOTAL_SECONDS*2
else:
    # Total number of ticks to generate (double the total seconds
    TOTAL_SECONDS=86400*2
    TICK_COUNT=TOTAL_SECONDS*2

# Log the total seconds and tick count to be generated
logger.info(f"TOTAL_SECONDS={TOTAL_SECONDS}")
logger.info(f"TICK_COUNT={TICK_COUNT}")

# Calculate interval time between ticks in seconds and milliseconds
parts = str(round((float(TOTAL_SECONDS)/TICK_COUNT), 3)).split('.')
INTERVAL_TIME_SEC=int(parts[0])
INTERVAL_TIME_MS=int(parts[1]) * 100
logger.info(f"Interval time [{INTERVAL_TIME_SEC}] seconds")
logger.info(f"Interval time [{INTERVAL_TIME_MS}] milliseconds")

# Define constants for currency pairs being simulated
MRVZAR = "MRVZAR"
WAKMRV = "WAKMRV"
 # Flag indicating whether to produce messages to Kafka
PRODUCE_TO_KAFKA=True

# Seed random number generators for reproducibility of generated data
rnd_mrv.seed(27418001)
rnd_wak.seed(948342783)


# Callback function executed when a message is successfully sent to Kafka
def on_send_success(record_metadata):
    logger.debug(record_metadata.topic, record_metadata.partition, record_metadata.offset)


# Callback function executed when there is an error sending a message to Kafka
def on_send_error(excp):
    logger.error('Send failed for some reason', exc_info=excp)


# Function to establish a connection to the Kafka producer
def connect_to_kafka():
    producer = KafkaProducer(bootstrap_servers=KAFKA_SERVERS, 
                             key_serializer=lambda v: json.dumps(v).encode('utf-8'),
                             value_serializer=lambda v: json.dumps(v).encode('utf-8'))
    logger.info('Producer constructed...')
    return producer


# Function to produce messages to a specified Kafka topic with retries on failure
def produce_to_kafka(producer, topic, key, record):
    for _ in range(100):
        future = producer.send(topic, key=key, value=record)
        try:
            rm = future.get(timeout=10)
            logger.debug(f"Produced record: {rm}")
            return
        except KafkaError as ke:
            logger.exception("Failed to produce the message", ke)
            time.sleep(0.5)


# Function to store the last processed index into a file for tracking progress between runs
def store_idx(idx):
    with open("idx_data.dat", mode='+w') as f:
        f.write(f"{idx}\n")
        f.close()


# Function to read the last processed index from the index file; returns zero if not found
def read_last_idx() -> int:
    idx_file = PosixPath('idx_data.dat')
    if not idx_file.exists():
        return 0
    
    with open(idx_file, mode='+r') as f:
        lines = f.readlines()
        return int(lines[0])
    

# Function to generate a tick data record with bid and ask prices based on random values 
def generate_tick(pair_name, generator, tick_datetime):
    bid_price = round(generator.uniform(1.0, 2.0), 4)
    spread = round(generator.uniform(0.01, 0.05), 4)
    ask_price = round(bid_price + spread, 4)
        
     # Create a dictionary containing tick data information 
    tick_data = {
            "timestamp": tick_datetime.strftime("%Y-%m-%d %H:%M:%S.%f"),
            "pair_name": pair_name,
            "bid_price": bid_price,
            "ask_price": ask_price,
            "spread": spread
        }
    
    return tick_data

mrv_counter = 0
wak_counter = 0
tick_datetime = datetime(2024, 1, 1, 0, 0, 0)
try:
    producer = connect_to_kafka()
    last_idx = read_last_idx()
    logger.debug(f"Loaded last_idx: {last_idx}")
    STARTING=True
    for idx in range(TICK_COUNT):
        tick_datetime = tick_datetime + timedelta(seconds=INTERVAL_TIME_SEC, milliseconds=INTERVAL_TIME_MS + rnd_mrv.randint(-100, 100))
        run_active = (not idx < last_idx)
        if run_active and STARTING:
            logger.info(f'Starting at idx: {idx}')
            STARTING=False      

        tick_data = generate_tick(MRVZAR, rnd_mrv, tick_datetime)
        if run_active:
            mrv_counter += 1
            if PRODUCE_TO_KAFKA:
                produce_to_kafka(producer=producer, topic=TOPIC_NAME, key=f"{tick_data['pair_name']}-{tick_data['timestamp'][:16]}", record=tick_data)
            store_idx(idx=idx)

        tick_data = generate_tick(WAKMRV, rnd_mrv, tick_datetime)
        if run_active:
            wak_counter += 1
            if PRODUCE_TO_KAFKA:
                produce_to_kafka(producer=producer, topic=TOPIC_NAME, key=f"{tick_data['pair_name']}-{tick_data['timestamp'][:16]}", record=tick_data)
            store_idx(idx=idx)

        if idx > 0 and idx % 100 == 0:
            if run_active:
                if PRODUCE_TO_KAFKA:
                    producer.flush()
                    time.sleep(0.2)

        if idx > 0 and idx % 1000 == 0:
            logger.info('Generated 1000 tick events...')

except KeyboardInterrupt:
    logger.debug("Producer stopped.")

# Log completion message detailing counts of generated ticks and final datetime processed 
producer.flush(timeout=10)
producer.close()
logger.info(f"Completed tick generation, MRVZAR [{mrv_counter}], WAKMRV [{wak_counter}], Total [{mrv_counter + wak_counter}] datetime [{tick_datetime}]")

os.unlink('idx_data.dat')


# TODO : Summarizing Forex Data

# Step 1: Define Data Structure for Summary Output
# - Create a structure that will hold summarized forex data.
# - Include fields such as:
#   - Open price,
#   - Close price,
#   - High price,
#   - Low price,
#   - Time frame (M1, M30, H1).

# Step 2: Extract Raw Forex Data from Source (e.g., Redpanda)
# - Implement a function that connects to Redpanda and retrieves raw forex data.
# - Ensure it retrieves relevant fields such as timestamps and prices.

# Step 3: Aggregate Data by Time Frame
# - Implement logic that processes raw forex data into specified time frames:
#     - M1 (minute),
#     - M30 (30 minutes),
#     - H1 (hour).
# - For each time frame:
#     - Calculate open price (first price in interval),
#     - Calculate close price (last price in interval),
#     - Determine high price (maximum price during interval),
#     - Determine low price (minimum price during interval).

# Step 4: Calculate Technical Indicators
# - Implement functions to calculate:
#     - Exponential Moving Average (EMA):
#         - EMA based on open price looking back over specified periods (8 and then again over period of length of your choice).
#     - Average True Range (ATR):
#         - ATR based on open price looking back over specified periods (8 and then again over period of length of your choice).

# Step 5: Store Summarized Data in Desired Format/Location
# - Decide where to store summarized forex data.
# - Implement functionality that writes summarized records into CSV files or stores them in a database.

# Step6 : Logging Progress and Errors During Execution.
# - Add logging statements throughout your codebase.
# - Log key events such as start/end of summarization process and any errors encountered.

