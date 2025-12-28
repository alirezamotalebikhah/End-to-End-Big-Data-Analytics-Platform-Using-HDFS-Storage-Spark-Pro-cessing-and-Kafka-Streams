# End-to-End Big Data Analytics Platform Using HDFS, Spark, and Kafka

## Project Overview

This is a comprehensive real-time data analytics platform designed to process and analyze NYC taxi trip data at scale. The project demonstrates a complete big data pipeline using industry-standard tools including Hadoop, Spark, Kafka, and Python, showcasing both batch and real-time data processing capabilities.

### Objectives

- Understand and implement the five V's of Big Data (Volume, Velocity, Variety, Veracity, Value)
- Build a distributed data processing pipeline using Hadoop HDFS and MapReduce
- Implement real-time data streaming with Apache Kafka and Spark Streaming
- Create interactive dashboards for data visualization and real-time analytics
- Compare batch processing (Hadoop) and stream processing (Spark) approaches

---

## Architecture Overview

```
┌─────────────────┐
│   Data Source   │  (NYC Taxi Data)
└────────┬────────┘
         │
    ┌────▼─────────────────────────────┐
    │                                   │
┌───▼─────┐                      ┌──────▼─────┐
│  Batch  │                      │   Streams  │
│Processing│                      │ Processing│
│ (Hadoop) │                      │  (Kafka)  │
└───┬─────┘                      └──────┬─────┘
    │                                   │
┌───▼──────────────────────────────────▼────┐
│      Spark Processing & Analytics         │
│   (Distributed Computing Framework)       │
└───────────────┬──────────────────────────┘
                │
        ┌───────▼────────┐
        │  Interactive   │
        │  Dashboard     │
        │  (Jupyter)     │
        └────────────────┘
```

---

## Project Components

### 1. Data Acquisition & Preprocessing 

- Source: [NYC Taxi & Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- Format: CSV to Parquet conversion
- Files:
  - `chage to csv.py` - Data format conversion
  - `data/` - Processed dataset directory

### 2. Hadoop Batch Processing

- MapReduce Jobs for large-scale data analysis
  - `Mapper.py` - Mapper implementation
  - `Reducer.py` - Reducer implementation
- Hadoop Streaming for Python-based processing
- Key Metrics:
  - Total trips per day
  - Average trip distance
  - Trip duration distribution

### 3. Apache Spark Analytics

- PySpark for distributed processing
- Filtering and aggregation operations
- Location-based trip analysis
- Files:
  - `connectio_spark.py` - Spark connection setup
  - `spark_test.ipynb` - Spark testing notebook

### 4. Real-Time Streaming

- Apache Kafka for message streaming
- Spark Streaming for real-time processing
- Files:
  - `Kafka_stram.py` - Kafka producer/consumer
  - `consumer_kafka.py` - Data consumption
  - `stream and dash.py` - Streaming + Dashboard integration

### 5. Interactive Dashboard

- Real-time metrics visualization
- Historical trend analysis
- Trip statistics and distribution
- Files:
  - `dashboard.py` - Streamlit/Flask dashboard
  - `Dashbord.ipynb` - Jupyter-based dashboard
  - `figs/` - Generated visualizations

---

## Getting Started

### Prerequisites

- Python 3.8+
- Java 8+ (for Hadoop)
- Docker & Docker Compose (for containerized setup)
- 4GB+ RAM minimum
- 20GB+ storage for data and logs

### Installation

#### 1. Clone the Repository
```bash
git clone https://github.com/alirezamotalebikhah/End-to-End-Big-Data-Analytics-Platform-Using-HDFS-Storage-Spark-Pro-cessing-and-Kafka-Streams.git
cd End-to-End-Big-Data-Analytics-Platform-Using-HDFS-Storage-Spark-Pro-cessing-and-Kafka-Streams
```

#### 2. Set Up Virtual Environment
```bash
python -m venv env
source env/bin/activate  # On Windows: env\Scripts\activate
```

#### 3. Install Python Dependencies
```bash
pip install -r requirements.txt
```

#### 4. Docker Setup (Recommended)
```bash
docker-compose up -d
```

This will start:
- Hadoop NameNode (port 9870)
- Hadoop DataNode (port 9864)
- Spark Master (port 8080)
- Kafka Broker (port 9092)
- Zookeeper (port 2181)

---

## Usage Guide

### Phase 1: Data Preparation
```bash
# Convert CSV to Parquet format
python chage\ to\ csv.py

# Load and validate data
python test.py
```

### Phase 2: Hadoop Batch Processing
```bash
# Run MapReduce job
hadoop jar hadoop-streaming.jar \
  -input /user/hadoop/input \
  -output /user/hadoop/output \
  -mapper Mapper.py \
  -reducer Reducer.py
```

### Phase 3: Spark Processing
```bash
# Execute Spark jobs
spark-submit connectio_spark.py

# Or use Jupyter Notebook
jupyter notebook spark_test.ipynb
```

### Phase 4: Real-Time Streaming
```bash
# Terminal 1: Start Kafka Producer
python Kafka_stram.py

# Terminal 2: Consume with Spark Streaming
python consumer_kafka.py
```

### Phase 5: View Dashboard
```bash
# Option 1: Streamlit
streamlit run dashboard.py

# Option 2: Jupyter
jupyter notebook Dashbord.ipynb
```

---

## Key Metrics & Insights

The platform analyzes and visualizes:

| Metric | Description | Tool |
|--------|-------------|------|
| Trips per Day | Daily trip volume aggregation | MapReduce |
| Average Distance | Mean trip distance analysis | Spark SQL |
| Duration Distribution | Trip duration statistics | Spark Streaming |
| Location-Based Metrics | Pickups/dropoffs by location | PySpark |
| Real-Time Insights | Live streaming analytics | Kafka + Spark |

---

## Technologies Used

| Technology | Version | Purpose |
|-----------|---------|---------|
| Hadoop | 3.3+ | Distributed storage (HDFS) |
| MapReduce | - | Batch processing |
| Apache Spark | 3.0+ | Distributed computing |
| PySpark | - | Python Spark API |
| Apache Kafka | 3.0+ | Event streaming |
| Python | 3.8+ | Data processing scripts |
| Jupyter | - | Interactive analysis |
| Docker | 20.10+ | Container orchestration |

---

## Project Structure

```
workspace/hadoop/video/
├── data/
│   ├── green_tripdata_2025-01.csv
│   └── green_tripdata_2025-01.parquet
├── figs/                          # Generated visualizations
│   ├── 1.png through 19.png
├── spark/                         # Spark configuration
├── Mapper.py                      # MapReduce mapper
├── Reducer.py                     # MapReduce reducer
├── chage to csv.py                # Data conversion
├── connectio_spark.py             # Spark setup
├── consumer_kafka.py              # Kafka consumer
├── Kafka_stram.py                 # Kafka producer
├── dashboard.py                   # Dashboard application
├── Dashbord.ipynb                 # Dashboard notebook
├── stream and dash.py             # Integrated streaming dashboard
├── docker-compose.yml             # Docker configuration
├── Dockerfile                     # Container definition
├── .gitignore                     # Git ignore rules
├── Final_Project.ipynb            # Project overview
└── README.md                      # This file
```

---

## Data Processing Pipeline

### Batch Processing Flow
```
Raw CSV Data -> Validation -> HDFS Upload -> MapReduce -> Results
```

### Real-Time Processing Flow
```
Kafka Topic -> Spark Streaming -> Window Aggregation -> Dashboard
```

---

## Performance Considerations

### Batch Processing
- Throughput: ~100K records/minute
- Latency: Minutes to hours
- Use Case: Historical analysis, aggregations

### Real-Time Processing
- Throughput: ~10K events/second
- Latency: 1-5 seconds
- Use Case: Live monitoring, alerts

---

## Configuration

### Environment Variables
Create a `.env` file in the project root:
```bash
HADOOP_HOME=/path/to/hadoop
SPARK_HOME=/path/to/spark
KAFKA_HOME=/path/to/kafka
PYTHON_ENV=venv
```

### Docker Environment
Configured in `docker-compose.yml`:
- HADOOP_NAMENODE_HOST
- SPARK_MASTER_HOST
- KAFKA_BROKER_HOST

---

## Troubleshooting

### Common Issues

**Issue: Hadoop NameNode won't start**
```bash
# Clean up and restart
docker-compose down -v
docker-compose up -d
```

**Issue: Kafka connection refused**
```bash
# Check Kafka broker status
docker logs <kafka-container-id>

# Verify port 9092 is accessible
nc -zv localhost 9092
```

**Issue: Spark out of memory**
```bash
# Increase Spark executor memory in configs
spark.executor.memory 4g
spark.driver.memory 2g
```

---

## Learning Resources

- [Hadoop Official Documentation](https://hadoop.apache.org/)
- [Apache Spark Documentation](https://spark.apache.org/)
- [Kafka Quick Start](https://kafka.apache.org/quickstart)
- [PySpark API](https://spark.apache.org/docs/latest/api/python/)

---

## Contributing

Contributions are welcome! Please follow these steps:

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/improvement`)
3. Commit changes (`git commit -am 'Add new feature'`)
4. Push to branch (`git push origin feature/improvement`)
5. Submit a Pull Request

---

## Author

Alireza Motalebikhah

- GitHub: [@alirezamotalebikhah](https://github.com/alirezamotalebikhah)

---

## Support

For issues, questions, or suggestions:
- GitHub Issues: [Create an issue](https://github.com/alirezamotalebikhah/End-to-End-Big-Data-Analytics-Platform-Using-HDFS-Storage-Spark-Pro-cessing-and-Kafka-Streams/issues)
- Email: Contact via GitHub profile

---

## Acknowledgments

- Hamrah Academy - Project framework and guidance
- NYC TLC - For providing public taxi trip data
- Big Data Community - For open-source tools and frameworks

---