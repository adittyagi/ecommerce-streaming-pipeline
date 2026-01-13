# 🚀 Real-Time E-commerce Analytics Pipeline

[![Terraform](https://img.shields.io/badge/Terraform-v1.0+-623CE4?logo=terraform)](https://www.terraform.io/)
[![AWS](https://img.shields.io/badge/AWS-EMR%20|%20Kinesis%20|%20S3-FF9900?logo=amazon-aws)](https://aws.amazon.com/)
[![Python](https://img.shields.io/badge/Python-3.9+-3776AB?logo=python)](https://www.python.org/)
[![PySpark](https://img.shields.io/badge/PySpark-3.4+-E25A1C?logo=apache-spark)](https://spark.apache.org/)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

A production-grade streaming data pipeline built on AWS that processes real-time e-commerce clickstream and transaction data using Kinesis, EMR (Spark), and stores results in a data lake architecture on S3.

## 🏗️ Architecture

![Architecture Diagram](docs/images/architecture-diagram.png)

┌──────────────────────────────────────────────────────────────────────────────┐ │ REAL-TIME E-COMMERCE ANALYTICS PIPELINE │ ├──────────────────────────────────────────────────────────────────────────────┤ │ │ │ ┌──────────┐ ┌─────────────┐ ┌─────────────┐ ┌────────────────┐ │ │ │ Producer │───▶│ Kinesis │───▶│ Kinesis │───▶│ S3 Raw Layer │ │ │ │ (Python) │ │ Streams │ │ Firehose │ │ (Parquet) │ │ │ └──────────┘ └─────────────┘ └─────────────┘ └───────┬────────┘ │ │ │ │ │ ┌───────────────────────────────────────┘ │ │ ▼ │ │ ┌─────────────┐ ┌────────────────┐ ┌─────────────┐ │ │ │ EMR │───▶│ S3 Processed │───▶│ Athena │ │ │ │ (Spark) │ │ Layer │ │ Queries │ │ │ └─────────────┘ └────────────────┘ └─────────────┘ │ │ │ │ Infrastructure: Terraform │ Processing: PySpark │ Streaming: Kinesis │ └──────────────────────────────────────────────────────────────────────────────┘


## ✨ Features

- **Real-time Streaming**: Process millions of events per hour using Kinesis Data Streams
- **Scalable Processing**: Auto-scaling EMR cluster with PySpark for batch processing
- **Data Lake Architecture**: Three-layer data lake (Raw → Processed → Curated)
- **Infrastructure as Code**: Complete Terraform modules for reproducible deployments
- **Data Quality**: Built-in data validation and quality checks
- **Monitoring**: CloudWatch dashboards and alerts for pipeline health
- **Cost Optimized**: Spot instances, auto-scaling, and lifecycle policies

## 🛠️ Tech Stack

| Category | Technology |
|----------|------------|
| **Infrastructure** | Terraform, AWS |
| **Streaming** | Kinesis Data Streams, Kinesis Firehose |
| **Processing** | EMR, Apache Spark (PySpark) |
| **Storage** | S3, Parquet, Glue Data Catalog |
| **Query** | Athena |
| **Monitoring** | CloudWatch |
| **Languages** | Python, HCL, SQL |

## 📋 Prerequisites

- AWS Account with appropriate permissions
- AWS CLI configured (`aws configure`)
- Terraform >= 1.0.0
- Python >= 3.9
- Docker (optional, for local testing)

## 🚀 Quick Start

### 1. Clone the Repository

```bash
git clone https://github.com/YOUR_USERNAME/ecommerce-streaming-pipeline.git
cd ecommerce-streaming-pipeline

2. Set Up Python Environment

python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
pip install -r requirements.txt

3. Configure AWS Credentials

aws configure
# Or export environment variables
export AWS_ACCESS_KEY_ID="your-access-key"
export AWS_SECRET_ACCESS_KEY="your-secret-key"
export AWS_DEFAULT_REGION="us-east-1"

4. Deploy Infrastructure

cd terraform

# Initialize Terraform
terraform init

# Review the plan
terraform plan

# Deploy (this will take ~15-20 minutes)
terraform apply

5. Start Producing Data

cd ../producer

# Start clickstream producer
python clickstream_producer.py --stream-name <STREAM_NAME> --rate 100

# In another terminal, start transaction producer
python transaction_producer.py --stream-name <STREAM_NAME> --rate 50

6. Submit Spark Jobs

cd ../scripts
./submit_spark_job.sh clickstream_processor

📊 Data Flow

    Data Generation: Python producers simulate realistic e-commerce events
    Ingestion: Kinesis Data Streams receives real-time events
    Delivery: Kinesis Firehose batches and delivers data to S3 in Parquet format
    Processing: EMR Spark jobs transform and aggregate data
    Catalog: Glue Data Catalog maintains table metadata
    Query: Athena enables SQL queries on processed data

📁 Project Structure

├── terraform/          # Infrastructure as Code
├── producer/           # Data generators (Python)
├── spark_jobs/         # PySpark processing scripts
├── lambda/             # AWS Lambda functions
├── sql/                # Athena queries
├── scripts/            # Deployment and utility scripts
├── config/             # Configuration files
├── tests/              # Unit and integration tests
└── docs/               # Documentation

💰 Cost Estimation

Service
	

Estimated Monthly Cost (Dev)

EMR (m5.xlarge x 3)
	

~$300

Kinesis (2 shards)
	

~$30

S3 (100GB)
	

~$3

Firehose
	

~$10

Other
	

~$20

Total
	

~$363/month

    💡 Tip: Use terraform destroy when not in use to avoid charges!

🧹 Cleanup

cd terraform
terraform destroy

🧪 Running Tests

# Run all tests
pytest tests/ -v

# Run with coverage
pytest tests/ -v --cov=producer --cov=spark_jobs

🤝 Contributing

Contributions are welcome! Please read CONTRIBUTING.md for guidelines.

📝 License

This project is licensed under the MIT License - see the LICENSE file for details.

📧 Contact

Your Name - LinkedIn: linkedin.com/in/adit-tyagi-46939112b
    Email: adit.tyagi14@gmail.com
Project Link: https://github.com/adittyagi/ecommerce-streaming-pipeline

🙏 Acknowledgments

    AWS Documentation
    Terraform AWS Provider
    Apache Spark Documentation
