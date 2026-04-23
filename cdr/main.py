"""
Import info : 
    - csv : imported to handle csv operations.
    - faker : used to generate fake data, e.g phone numbers and URLS.
    - random : for generating random choices.
    - datetime : for date and time manipulations.
    - time : for sleep operations.
    - pathlib : for file path manipulations.
    - paramiko : for SFTP operations. 
    - logging : to log information and errors.
"""

import csv
from faker import Faker
from faker.providers import phone_number
from faker.providers import file
import random
from datetime import datetime, timedelta
import time
from pathlib import PosixPath
import paramiko
from paramiko import SSHClient

import logging
logger = logging.getLogger(__name__)
# sets up the logging to display messages with timestamps, names, and severity levels.
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',datefmt='%Y-%m-%d %H:%M:%S ')
# configures paramiko's logging to show warnings
logging.getLogger('paramiko').setLevel(level=logging.WARN)

# determines whether the scripts is running in a development or production env based on whether a user is set.
import os
environment = 'dev' if os.getenv('USER', '') != '' else 'prod'

# Config Data
# TODO : Work on this!
if environment == 'dev':
    SFTP_HOSTNAME = "localhost"  # Replace with your SFTP server address
    SFTP_PORT = 10022  # Default SFTP port
else:
    SFTP_HOSTNAME = "sftp"  # Replace with your SFTP server address
    SFTP_PORT = 22  # Default SFTP port

SFTP_USERNAME = "cdr_data"  # Replace with your SFTP username
SFTP_PASSWORD = "password"  # Replace with your SFTP password
SLEEP_TIME=1

"""
This defines how much data to generate based on the env. The number of lines generated
per second and the total duration differs betweem development and production nodes.
"""
if environment == 'dev':
    # 1 day in seconds
    TOTAL_SECONDS=86400*1
    # number of lines per file
    LINE_COUNT=1000
    # rate of line generation in development mode.
    LINES_PER_SECOND=1
    FILE_COUNT=int(round((TOTAL_SECONDS*LINES_PER_SECOND)/LINE_COUNT))
else:
    # 2 days in seconds
    TOTAL_SECONDS=86400*2
    LINE_COUNT=1000
    # higher rate for production
    LINES_PER_SECOND=5
    FILE_COUNT=int(round((TOTAL_SECONDS*LINES_PER_SECOND)/LINE_COUNT))

# logs the important parameters related to the data generated. 
logger.info(f"TOTAL_SECONDS={TOTAL_SECONDS}")
logger.info(f"LINE_COUNT={LINE_COUNT}")
logger.info(f"LINES_PER_SECOND={LINES_PER_SECOND}")
logger.info(f"FILE_COUNT={FILE_COUNT}")

INTERVAL_TIME_SEC=round((TOTAL_SECONDS/(FILE_COUNT)), 0)
logger.info(f"Interval time [{INTERVAL_TIME_SEC}ms]")
# an exception is raised if the interval time calculated is 0.
if INTERVAL_TIME_SEC == 0:
    raise Exception(f"INTERVAL_TIME_SEC can not be 0")

"""
This part of the code initializes Faker and adds providers for generating phone numbers
and file-related data. Seeds are set for reproducibility of random values.
"""
fake = Faker()
fake.add_provider(phone_number)
fake.add_provider(file)
Faker.seed(418001)
random.seed(27418001)

MSISDN_COUNT=50000
IP_ADDRESS_COUNT=500000
WEBSITE_URL_COUNT=500000
DEST_NR_COUNT=100000

# Generates lists of fake msisdns, IP addresses, website URLs, and destination numbers.
logger.info("Generating faker data...")
MSISDNS=[fake.msisdn() for _ in range(MSISDN_COUNT)]
IP_ADDRESSES=[fake.ipv4_public() for _ in range(MSISDN_COUNT)]
WEBSITE_URLS=[fake.url() for _ in range(MSISDN_COUNT)]
DEST_NRS=[fake.msisdn() for _ in range(MSISDN_COUNT)]
logger.info("Faker data created...")

#TODO : Find out about this count! 
cdr_voice_counter = 0
cdr_data_counter = 0

"""
Writes the current index to a file names 'idx_data.dat'. This helps track progress between runs.
"""
#TODO : Find out about the .dat extension.
def store_idx(idx):
    with open("idx_data.dat", mode='+w') as f:
        f.write(f"{idx}\n")
        f.close()

"""
Reads the last index from the 'idx_data.dat'. If the file does not exist, zero is returned.
"""
def read_last_idx() -> int:
    idx_file = PosixPath('idx_data.dat')
    if not idx_file.exists():
        return 0
    
    with open(idx_file, mode='+r') as f:
        lines = f.readlines()
        return int(lines[0])

"""
Attempts to connect to an SFTP server and upload a specified local file to a remote
location. It retires up to ten times if an error occurs during the connection or upload.
"""
def upload_file_to_sftp(local_file, remote_file):
    for i in range(10):
        try:
            ssh = SSHClient()
            ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            ssh.connect(hostname=SFTP_HOSTNAME, port=SFTP_PORT, username=SFTP_USERNAME, password=SFTP_PASSWORD, disabled_algorithms={'keys': ['rsa-sha2-256', 'rsa-sha2-512']})
            sftp = ssh.open_sftp()
            sftp.put(local_file, remote_file)
            logger.debug(f"File '{local_file}' successfully uploaded to '{remote_file}'.")
            sftp.close()
            ssh.close()
            time.sleep(2)
            return
        except Exception as e:
            logger.error(f"An error occurred: {e}")
            time.sleep(1)

"""
Creates a list of records simulating data usage events (CDR data), including fields
like msisdn, tower id, bytes uploaded/downloaded, data type, IP addrresses, website URLs,
and event datetime.
"""
def generate_cdr_data(file_datetime, num_records):
    data_types = ['video', 'audio', 'image', 'text', 'application']

    cdr_records = []
    for _ in range(num_records):
        record = {
            "msisdn": random.choice(MSISDNS),
            "tower_id": random.randint(1, 2000),
            "up_bytes": random.randint(100000, 1000000),
            "down_bytes": random.randint(100000, 1000000),
            "data_type": random.choice(data_types),
            "ip_address": random.choice(IP_ADDRESSES),
            "website_url": random.choice(WEBSITE_URLS),
            "event_datetime": fake.date_time_between(start_date=file_datetime, end_date=(file_datetime + timedelta(seconds=INTERVAL_TIME_SEC)))
        }
        cdr_records.append(record)

    logger.debug(f"Completed generating [{num_records}] cdr_data records")
    return cdr_records

"""
Generates records related to voice calls (CDR voice), including call type and duration.
"""
def generate_cdr_voice(file_datetime, num_records):
    call_types = ['voice', 'video']

    cdr_records = []
    for _ in range(num_records):
        record = {
            "msisdn": random.choice(MSISDNS),
            "tower_id": random.randint(1, 2000),
            "call_type": random.choice(call_types),
            "dest_nr": random.choice(DEST_NRS),
            "call_duration_sec": random.randint(1, 1800),
            "start_time": fake.date_time_between(start_date=file_datetime, end_date=(file_datetime + timedelta(seconds=INTERVAL_TIME_SEC)))
        }
        cdr_records.append(record)

    logger.debug(f"Completed generating [{num_records}] cdr_voice records")
    return cdr_records

#sets up starting datetime and reads the last processed index from 'idx_data.dat'
file_datetime = datetime(2024, 1, 1, 0, 0, 0)
last_idx = read_last_idx()
logger.info(f"Loaded last_idx: {last_idx}")
STARTING=True

"""
Iterates through the number of files to generate ('FILE_COUNT'). For each iteration:
    - updates the datetime by adding an interval.
    - generates CDR data and voice records.

"""
start_time = None
for idx in range(FILE_COUNT):
    start_time = time.time()
    file_datetime = file_datetime + timedelta(seconds=INTERVAL_TIME_SEC)
    logger.debug(f"Generating data for [{file_datetime}]")
    run_active = (not idx < last_idx)

    if run_active and STARTING:
        logger.info(f'Starting at idx: {idx}')
        STARTING=False

    cdr_data = generate_cdr_data(file_datetime=file_datetime, num_records=LINE_COUNT)
    cdr_data_counter += len(cdr_data)
    cdr_voice = generate_cdr_voice(file_datetime=file_datetime, num_records=LINE_COUNT)
    cdr_voice_counter += len(cdr_voice)

    #if processing is active, both CDR data and voice records are written to separate CSV files. 
    if run_active:
        with open('cdr_data.csv', mode='w', newline='') as file:
            writer = csv.DictWriter(file, fieldnames=["msisdn", "tower_id", "up_bytes", "down_bytes", "data_type", "ip_address", "website_url", "event_datetime"])
            writer.writeheader()
            writer.writerows(cdr_data)
        
        #logger added to notify when writing is completed and each csv file is uploaded to an SFTP server
        logger.debug('Completed writing out cdr_data.csv')
        dest_filename = f"cdr_data_{file_datetime.strftime('%Y%m%d_%H%M%S')}.csv"
        upload_file_to_sftp('cdr_data.csv', f"{dest_filename}")

        with open('cdr_voice.csv', mode='w', newline='') as file:
            writer = csv.DictWriter(file, fieldnames=["msisdn", "tower_id", "call_type", "dest_nr", "call_duration_sec", "start_time"])
            writer.writeheader()
            writer.writerows(cdr_voice)
        
        logger.debug('Completed writing out cdr_voice.csv')
        dest_filename = f"cdr_voice_{file_datetime.strftime('%Y%m%d_%H%M%S')}.csv"
        upload_file_to_sftp('cdr_voice.csv', f"{dest_filename}")

        store_idx(idx=idx)
        elapsed_time = (time.time() - start_time) * 1000
        remaining_time = max(0, (SLEEP_TIME * 1000) - elapsed_time)
        if environment == 'prod':
            time.sleep(0.1)

        logger.info('Generated 2 cdr files...')

#final logging and cleaning up. Deletes the index tracking file after processing is done.
logger.info(f'Completed data generation. cdr_data [{cdr_data_counter}], cdr_voice [{cdr_voice_counter}], files [{FILE_COUNT}]')
os.unlink('idx_data.dat')


#TODO : CDR Data - 1

# 1. Define Summary Intervals
# - Create a function to define time intervals for summarization (15 min, 30 min, 1 hr).

# 2. Aggregate Data
# - Implement a function to aggregate the generated CDR data based on defined intervals.
# - For each interval, summarize:
#   - Total call volume by type (e.g., voice, video).
#   - Total data usage by type (e.g., audio, video, etc.).

# 3. Create Summary Structure
# - Define a data structure to hold summarized data for each interval.
# - Ensure it includes:
#   - `datetime` (start of the summary range).
#   - `msisdn` (the mobile number).
#   - Call statistics (type and volume).
#   - Data usage statistics (type and volume).

# 4. Iterate Through Data
# - Loop through the generated CDR records and populate the summary structure.
# - Ensure that records falling within the same interval are aggregated correctly.

# 5. Output Summary
# - Write the summarized data to a CSV file or another appropriate format.
# - Ensure the output format matches the required fields.


#TODO: CDR Data - 2

# 1. Track User Interactions
# - Create a mechanism to track user interactions with tower IDs over time.
# - Store relevant details such as `msisdn`, `tower_id`, and timestamps of interactions.

# 2. Define Session Logic
# - Implement logic to identify sessions based on consecutive interactions with a tower ID.
# - A session should be defined as more than two consecutive interactions.

# 3. Create Session Structure
# - Define a data structure to hold session information, including:
#   - `msisdn`
#   - `tower_id`
#   - `session_start` (time of first interaction in the session)
#   - `session_end` (time of last interaction in the session)

# 4. Aggregate Sessions
# - Loop through user interaction records to identify and aggregate sessions.
# - Ensure that sessions are correctly tracked and that start and end times are accurately recorded.

# 5. Output Session Summary
# - Write the session data to a CSV file or another appropriate format.
# - Ensure it includes all required fields as specified.

# 6. Testing & Validation
# - Implement unit tests or validation checks to ensure that both summarization and session tracking work as expected.
# - Test with various datasets to confirm accuracy.
