# Data Engineering Project 2024

See https://dev.curriculum.wethinkco.de/dataengineering/de-project/project-intro/ for instructions.

# Overview :
This guideline provided in the curriculum site describe the components of a telecommunications data processing
system, including CDR processing, CRM data managements, and forex data generation.

## Components :
<U>CDR</u> (Call Data Record) : Fictitious data delivered to the sftp (Secure File Transfer Protocol) in the format of a csv. 
<br>

    CDR Data:
    - msisdn : Cellphone number.
    - tower_id : Tower connection ID.
    - up_bytes : Uploaded bytes.
    - down_bytes : Downloaded bytes.
    - data_type : Session information type.
    - ip_address : Service server IP.
    - website_url : Session interaction URL.
    - event_datetime : Session timestamp (in microseconds for precision).<br>

    CDR Voice : 
    - msisdn : Cellphone number
    - tower_id : Tower ID
    - call_type : Phone call type.
    - dest_nr : Destination number
    - call_duration_sec : Call duration in seconds
    - start_time : Call timestamp (microseconds for precision)

- NOTE : Container exits with code 0 after the CDR file generation.<br>
There are no primary or secondary keys yet. (?)


<u>CRM</u> (Customer Record Management) : Generates CRM and writes it to the "wtc_prod" database on PostgreSQL. ("postgres") 
<br>

    Database Tables :
    - accounts : User account information.
    - addresses : Account-related address information.
    - devices  :Account-related device information.
- NOTE : Container exits with code 0 after CRM data generation.


<u> Forex</u> : Currency generator for fictitious currency pairs.
<br>
    
    Tick Data (sent to "tick-data" topic on Redpanda)
    - timestamp : Tick time (microseconds for precision)
    - pair_name : Currency pair ("MRVZAR" or "WAKMRV")
    - bid_price : Pair bid price
    - ask_price : Pair ask price
    - spread : Pair spread
- NOTE : Container exits with code 0 after tick data generation.

<u>PostgreSQL Server</u> : Database instance containing multiple databases and schemas. 
<br>
    
    Database structure : 
    1. wtc_prod (Production Space - Read Only)
        - crm_system : CRM data from "crm" container
    2. wtc_analytics (Data Lake - Read/Write)
        - cdr_data : CDR data storage
        - crm_data : CRM data storage
        - forex_data : Forex data storage
        - prepared_layers : Prepared analytical layers.
        NOTE : Admin credentials are set to usernamee = postgres and password = postgres

<u>Redpanda Cluster</u> : Three-node for information buffering.
<br>
    
    Configuration
    - Initial topic: tick-data
    - Implementation: C++ version of Apache Kafka
    - Purpose: Resource usage optimization.


<u>Redpanda Console</u> : 
    UI interface for monitoring:<br>
      - Cluster status<br>
      - Node status<br>
      - Topic management
<br>

<u>SFTP Server</u> : Hosts generated CDR data files. 
<br>
     
    Acess Credentials
    - Username: cdr_data
    - password: password

## Deliverables : 
    
<u>CDR Data Deliverables</u> : <br>
    CDR DATA(1) : Summary of Call and Data usage. <br>

        - Overview : This deliverable summarizes CDR data on a 15- and 30-minute, and 1-hour basis.
        -Required fields : 
            - datetime : Start of the summary range
            - msisdn : The mobile number assosciated with the summary.
            - Call statistics : Summarized by type and volume.
            - Data usage : Summarized by the type and volume.


<u>CDR DATA(2) : User interaction with towers.</u> <br>

        - Overview : This deliverable provides a summary of user interactions with specific cell towers over time.
        - Required fields : 
            - msisdn : The mobile number assosciated with the interaction.
            - tower_id : Identifier for the interacted tower.
            - session start: Time when the interaction started.
            - session end : Time when the interaction ended. 
        - Session definition : A session is defined as more than two consecutive interactions with the same tower.
        

<U>CRM DATA DELIVERABLE</U> :<br> CRM Data(1) : Flattened User Data Structure
<br>

        - Overview : This deliverable creates flattened structure from raw CRM data to present user
        and device information along with financial metrics.
        - Required fields : 
            - User info : Details about the user.
            - Device info : Information about the user's device.
            - Running balance : Calculated based on call time and data usage in WAK, using
                - 1ZAR per minute, billed per second
                - 49 ZAR billed per GB, billed per byte.
        - Summary frequency : Generated at an hourly level using average pricing for accumulated values.

<U>FOREX DATA DELIVERABLE</U> <BR> Forex Data(1) : Market Summary <br>

        -Overview : This deliverable summarizes forex data for WAKMRV and MRVZAR, providing key market indicators.
        - Required fields : 
            - Open, close, high, and low values rolled into M1, M30 and H1 intervals.
        - Technical indicators : 
            - EMA (Exponential Moving Average) based on open price for lookbacks of 8 and 21 time units.
            - ATR (Average True Range) based on open price for lookbacks of 8 and 21 time units.

CONCLUSION ON DELIVERABLES :<BR>
        
        The prepared layer deliverables are essential for analyzing telecommunications data, user behaviour
        and financial metrics. By summarizing CDRs, CRM data and forex information, organizations
        can gain valuable insights that drive decision-making processes in their operations.

## RECOMMENDATIONS  :

        - Containerization : Deploy code and artefacts in a containerized fashion.

        - Logging : 
            - extensive logging for debugging.
            - logs should be in a standardized format.
            - the ability to parse logs by machine should be considered.
        
        - Metadata : 
            - all developed systems should capture metrics. 
            - the metrics should be graphed for easy consumption  (Grafana is recommended)
            - relevant alerts should be defined to ensure systems are performing as expected. These only 
                need to be defined, not created.
            - functional stubs should be built in for critical alerting

        - Architecture : 
            - consider the resilience of architecture.
            - this does not need to built, but shown as capable, and potential failure points and other
            issues can be identified and discussed during the presentation

            -ScyllaDB : this is recommended for the best performance and design outcome, however it 
            is not required to use either of these as the backend for the REST API.

        Expected API response : "http://localhost:18089/data_usage?msisdn=2712345678&start_time=20240101010203&end_time=20240101010203"

        Expected format : should be a json

        {
	"msisdn": "2712345678",
	"start_time": "",
	"end_time": "",
	"usage": [
        {
            "category": "data",
    "usage_type": "video",
            "total": 12312323,
            "measure": "bytes",
            "start_time": "2024-01-01 00:00:00"
    },
        {
            "category": "data",
            "usage_type": "video",
            "total": 987654,
            "measure": "bytes",
            "start_time": "2024-01-01 01:00:00"
    },
        {
            "category": "call",
            "usage_type": "voice",
            "total": 89,
            "measure": "seconds",
            "start_time": "2024-01-01 00:00:00"
    },
        {
            "category": "call",
            "usage_type": "video",
            "total": 179,
            "measure": "seconds",
            "start_time": "2024-01-01 01:00:00"
    },
    .....
    ]
}
