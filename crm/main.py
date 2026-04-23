#Imports the necessary libraries for database interaction and data integration
from sqlalchemy import create_engine, text
#orm is imported for handling sessions.
from sqlalchemy.orm import sessionmaker
#library for generating fake data.
from faker import Faker
from faker.providers import phone_number
from faker.providers import file
import random
import time
from datetime import datetime
from datetime import timedelta
#for handling file paths in a PosixPath-complaint way.
from pathlib import PosixPath

#for logging configurations
import logging
# creates a logger object for this module.
logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',datefmt='%Y-%m-%d %H:%M:%S ')

# determines the environmeny (development or production)
import os
environment = 'dev' if os.getenv('USER', '') != '' else 'prod'

# Config data based on the environment
# Config data
if environment == 'dev':
    #Local database URL for development.
    DATABASE_URL = "postgresql://postgres:postgres@localhost:15432/wtc_prod"
else:
    #Production database URL
    DATABASE_URL = "postgresql://postgres:postgres@postgres:5432/wtc_prod"

#Sets the total seconds and transactions based on the environment
if environment == 'dev':
    #number of seconds in one day.
    TOTAL_SECONDS=86400
    #total transactions to generate in development.
    TOTAL_TRANSACTIONS=5000
else:
    #two days in seconds
    TOTAL_SECONDS=86400*2
    #total transactions to generate in production. 
    TOTAL_TRANSACTIONS=5000*10

#logs the total seconds and transactions to be generated
logger.info(f"TOTAL_SECONDS={TOTAL_SECONDS}")
logger.info(f"TOTAL_TRANSACTIONS={TOTAL_TRANSACTIONS}")

#calculates the interval time for the transaction generation ( in seconds)
INTERVAL_TIME_SEC=round((TOTAL_SECONDS/(TOTAL_TRANSACTIONS)), 0)/3
logger.info(f"Interval time [{INTERVAL_TIME_SEC}]")
if INTERVAL_TIME_SEC == 0:
    raise Exception(f"INTERVAL_TIME_SEC can not be 0")

#Defines the maximum account and device IDs for random generation limits
MAX_ACCOUNT_ID=99999
MAX_DEVICE_ID=99999

##logs a message that indicates that the script will wait for PostgreSQL to startup
logger.info('Sleeping 5secs to wait for postgresql startup...')
time.sleep(5)

# creates a database engine using the specified DATABASE_URL
engine = create_engine(DATABASE_URL)
#Created a session factory bound to the engine.
Session = sessionmaker(bind=engine)
#instantiates a session
session = Session()

#Initializes the Faker instance and adds providers for generating fake data
fake = Faker()
fake.add_provider(phone_number)
fake.add_provider(file)
#seed faker for reproducibility of generated data
Faker.seed(418001)
random.seed(27418001)

#defines the counts for msisdns and postcodes to generate fake data lists
MSISDN_COUNT=50000
POST_CODE_COUNT=20000

#generates the lists of fake data
MSISDNS=[fake.msisdn() for _ in range(MSISDN_COUNT)]
POST_CODES=[fake.postcode().replace("'", "") for _ in range(POST_CODE_COUNT)]


#function that stores SQL queries into a file for later review and debugging
def store_sql(line):
    with open("sql_queries.dat", mode='a') as f:
        f.write(f"{line}\n")
        f.close()


#function to store the last index processed into a file
def store_idx(idx):
    with open("idx_data.dat", mode='+w') as f:
        f.write(f"{idx}\n")
        f.close()


#function to read the last index processed; returns 0 if not found
def read_last_idx() -> int:
    idx_file = PosixPath('idx_data.dat')
    if not idx_file.exists():
        return 0
    
    with open(idx_file, mode='+r') as f:
        lines = f.readlines()
        return int(lines[0])


#function that generates SQL statements for updating or inserting account information into the DB
def gen_account_sql(fake, account_id, file_datetime):
    logger.debug('Updating account')
    #generates a fake name and email then cleans it by removing single quotes.
    owner_name = fake.name().replace("'", "")
    email = fake.email().replace("'", "")
    phone_number = random.choice(MSISDNS)
    sql = f"""
        INSERT INTO crm_system.accounts (account_id, owner_name, email, phone_number, modified_ts)
        VALUES ({account_id}, '{owner_name}', '{email}', '{phone_number}', '{file_datetime.strftime('%Y-%m-%d %H:%M:%S.%f')}')
        ON CONFLICT (account_id) DO UPDATE
        SET owner_name = EXCLUDED.owner_name, email = EXCLUDED.email, phone_number = EXCLUDED.phone_number, modified_ts = EXCLUDED.modified_ts;
        """
    
    return sql


#function that generates SQL statements for updating or inserting address information into the DB
def gen_address_sql(fake, account_id, file_datetime):
    logger.debug('Updating address')
    street_address = fake.street_address().replace("'", "")
    city = fake.city().replace("'", "")
    state = random.choice(["EC", "FS", "GP", "KZN", "LP", "MP", "NC", "NW", "WC"])
    postal_code = random.choice(POST_CODES)
    country = "ZAR"

    sql = f"""
        INSERT INTO crm_system.addresses (account_id, street_address, city, state, postal_code, country, modified_ts)
        VALUES ({account_id}, '{street_address}', '{city}', '{state}', '{postal_code}', '{country}', '{file_datetime.strftime('%Y-%m-%d %H:%M:%S.%f')}')
        ON CONFLICT (account_id) DO UPDATE
        SET street_address = EXCLUDED.street_address, city = EXCLUDED.city, state = EXCLUDED.state, 
        postal_code = EXCLUDED.postal_code, country = EXCLUDED.country, modified_ts = EXCLUDED.modified_ts;
        """
    
    return sql


# function to generate SQL statements for updating or inserting device information into the database 
def gen_device_sql(MAX_DEVICE_ID, account_id, file_datetime):
    logger.debug('Updating device')
    device_id = random.randint(10000, MAX_DEVICE_ID)  # Random unique device ID
    device_name = random.choice(['iPhone 14 Pro Max', 'iPhone 14 Pro', 'iPhone 14', 'iPhone 13 Pro Max', 'iPhone 13 Pro', 'iPhone 13', 'iPhone 12 Pro Max', 'iPhone 12 Pro', 
            'iPhone 12', 'iPhone 11 Pro Max', 'iPhone 11 Pro', 'iPhone 11', 'Samsung Galaxy S23 Ultra', 'Samsung Galaxy S23+', 'Samsung Galaxy S23', 
            'Samsung Galaxy S22 Ultra', 'Samsung Galaxy S22+', 'Samsung Galaxy S22', 'Samsung Galaxy Note 20 Ultra', 'Samsung Galaxy Note 20', 
            'Samsung Galaxy Z Fold 4', 'Samsung Galaxy Z Flip 4', 'Samsung Galaxy Z Fold 3', 'Samsung Galaxy Z Flip 3', 'Samsung Galaxy A54', 
            'Samsung Galaxy A53', 'Samsung Galaxy A52', 'OnePlus 11', 'OnePlus 10 Pro', 'OnePlus 9 Pro', 'OnePlus 9', 'OnePlus Nord 2', 
            'Google Pixel 7 Pro', 'Google Pixel 7', 'Google Pixel 6 Pro', 'Google Pixel 6', 'Google Pixel 5', 'Xiaomi 13 Pro', 'Xiaomi 13', 
            'Xiaomi 12 Pro', 'Xiaomi 12', 'Xiaomi Mi 11 Ultra', 'Xiaomi Mi 11', 'Oppo Find X5 Pro', 'Oppo Find X5', 'Oppo Reno 8 Pro', 'Oppo Reno 8', 
            'Vivo X80 Pro', 'Vivo X80', 'Vivo X70 Pro+', 'Sony Xperia 1 IV', 'Sony Xperia 5 IV', 'Motorola Edge 30 Pro', 'Motorola Edge 30', 
            'Motorola Razr 2022', 'Huawei P50 Pro', 'Huawei Mate 40 Pro', 'Huawei Mate 40', 'Nokia G60 5G', 'Nokia X20', 'TCL Stylus 5G', 
            'Realme GT 2 Pro', 'Realme GT 2', 'Realme 9 Pro+', 'Asus ROG Phone 6 Pro', 'Asus ROG Phone 6', 'Honor Magic4 Pro', 'Honor V40 Pro', 
            'Honor 50 Pro', 'Infinix Zero 5G', 'Infinix Note 11 Pro', 'Sharp Aquos R6', 'LG V60 ThinQ', 'LG Wing', 'LG Velvet', 'ZTE Axon 20', 
            'ZTE Axon 30 Ultra', 'ZTE Axon 30', 'BlackBerry Key2', 'BlackBerry Key2 LE', 'Alcatel 3X (2019)', 'Alcatel 1S (2021)', 'Gionee M12', 
            'Gionee F9 Plus', 'Micromax IN Note 1', 'Micromax IN 1B', 'Lava Agni 5G', 'Lava Z2', 'Panasonic Eluga I8', 'Panasonic Eluga Ray 800', 
            'Karbonn Titanium Jumbo', 'Karbonn Smart A12 Star', 'Celkon Millennia Q450', 'Celkon Campus A35K', 'Spice F302', 'Spice Stellar Mi-435', 
            'Videocon A55HD', 'Videocon V50FG', 'XOLO Era 4X', 'XOLO Black 1X'])
    device_type = random.choice(["Mobile", "Tablet", "Laptop", "Desktop"])
    device_os = random.choice(["iOS", "Android", "Windows", "macOS", "Linux"])

    sql = f"""
        INSERT INTO crm_system.devices (device_id, account_id, device_name, device_type, device_os, modified_ts)
        VALUES ({device_id}, {account_id}, '{device_name}', '{device_type}', '{device_os}', '{file_datetime.strftime('%Y-%m-%d %H:%M:%S.%f')}')
        ON CONFLICT (device_id) DO UPDATE
        SET device_name = EXCLUDED.device_name, device_type = EXCLUDED.device_type, device_os = EXCLUDED.device_os, modified_ts = EXCLUDED.modified_ts;
        """
    
    return sql

# Initialize Faker with UK locale settings 
fake = Faker('en-uk')
modified_datetime = datetime(2024, 1, 1, 0, 0, 0)
last_idx = read_last_idx()
logger.debug(f"Loaded last_idx: {last_idx}")
#flag that indicates whether processing has started
STARTING=True
event_counter = 0
#loops through the total numbers of transactions to be generated
for idx in range(TOTAL_TRANSACTIONS):
    run_active = (not idx < last_idx)
    if run_active and STARTING:
        logger.info(f'Starting at idx: {idx}')
        STARTING=False

    with engine.connect() as connection:
        account_id = random.randint(10000, MAX_ACCOUNT_ID)

        time_increment = (random.randint(1, 500))
        modified_datetime = modified_datetime + timedelta(seconds=INTERVAL_TIME_SEC, milliseconds=time_increment)
        sql = gen_account_sql(fake, account_id, modified_datetime)
        if run_active:
            connection.execute(text(sql))
            connection.commit()
            event_counter += 1

        time_increment = (random.randint(1, 500))
        modified_datetime = modified_datetime + timedelta(seconds=INTERVAL_TIME_SEC, milliseconds=time_increment)
        sql = gen_address_sql(fake, account_id, modified_datetime)
        time_increment = (random.randint(1, 10) / 10)
        if run_active:
            connection.execute(text(sql))
            connection.commit()
            event_counter += 1

        time_increment = (random.randint(1, 500))
        modified_datetime = modified_datetime + timedelta(seconds=INTERVAL_TIME_SEC, milliseconds=time_increment)
        sql = gen_device_sql(MAX_DEVICE_ID, account_id, modified_datetime)
        if run_active:
            connection.execute(text(sql))
            connection.commit()
            event_counter += 1
            # small sleep between iterations to avoid overwhelming the database
            time.sleep(0.05)

        if idx > 0 and idx % 1000 == 0:
            logger.info('Generated 1000 CRM events...')

        store_idx(idx=idx)
        

logger.info(f"Completed the generation of [{event_counter}] CRM events")
os.unlink('idx_data.dat')


# TODO: Summarizing CRM Raw Data

# 1. Define the Data Structure
# - Create a flattened data structure to hold summarized information.
#   Ensure it includes fields for:
#   - User information (e.g., name, email, phone number).
#   - Device information (e.g., device name, type, OS).
#   - Running balance based on call time and data usage.

# 2. Set Up Pricing Constants
# - Define constants for pricing calculations:
#   - 1 ZAR per minute for voice calls, billed per second.
#   - 49 ZAR per GB for data usage, billed per byte.

# 3. Extract Raw Data
# - Implement a function to extract raw CRM data from the database.
#   Ensure this function retrieves necessary fields related to user info,
#   device info, call time, and data usage.

# 4. Calculate Running Balances
# - Create a function to calculate running balances based on call time and data usage.
#   For each user, accumulate the total call duration and data used within the specified time frame (hourly).
#   Convert these totals into monetary values using the defined pricing constants.

# 5. Summarize Data by Hour
# - Implement logic to summarize the extracted data on an hourly basis.
#   Group records by hour and aggregate user info, device info, and calculated balances.

# 6. Store Summary in High Velocity Store (HVS)
# - Choose a suitable high-velocity store (e.g., Redis, Apache Kafka) for storing the summarized data.
# - Implement a function to push the summarized records into this store with near real-time latency (<60 seconds).

# 7. Log Summary Process
# - Add logging statements throughout the process to track progress and any potential issues.
#   Log key metrics such as the number of records processed and any errors encountered.

# 8. Testing & Validation
# - Create unit tests to validate that the summary calculations are correct.
# - Test with different datasets to ensure robustness and accuracy of the summary generation.

# 9. Documentation
# - Document the functions created, including their inputs, outputs, and purpose.
# - Provide examples of how to use these functions in the context of summarizing CRM raw data.
