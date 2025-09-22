# ETL Pipeline with AWS, Airflow, and Streamlit

This project demonstrates a complete ETL (Extract, Transform, Load) pipeline built entirely on **AWS services**, orchestrated with **Apache Airflow**, and visualized with **Streamlit**.

---

## 🚀 Architecture

- **Data Source:** AWS RDS (PostgreSQL) instance holding sales data  
- **Staging Area:** AWS S3 for storing transformed data as CSV  
- **Orchestration:** Apache Airflow running in Docker on an AWS EC2 instance  
- **Data Warehouse:** Amazon Redshift for analytical querying  
- **Visualization:** Streamlit dashboard running on the same EC2 instance  

---

## 📂 Project Structure

```
.
├── dags/
│   └── sales_etl_dag.py
├── data/
│   └── sales.csv
├── scripts/
│   ├── transform.py
│   └── load_initial_data.py
├── streamlit/
│   └── app.py
├── .env
├── docker-compose.yaml
├── Dockerfile
├── requirements.txt
└── README.md
```

---

## ⚙️ Setup Instructions

### 1. AWS Infrastructure Setup
- Create an **S3 Bucket**  
- Launch an **RDS PostgreSQL instance**  
- Launch a **Redshift Cluster**  
- Launch an **EC2 instance** (e.g., Amazon Linux 2, t2.micro)  
- Configure an **IAM Role** with permissions (S3, Redshift, RDS) and attach it to the EC2 instance  
- Configure **Security Groups** to allow traffic between services  

---

### 2. Initial Data Load
- Place the `sales.csv` file in the `data/` directory  
- Update `scripts/load_initial_data.py` with your RDS credentials  
- Run the script locally to populate the RDS database  

---

### 3. EC2 & Airflow Setup
```bash
# SSH into your EC2 instance
ssh -i <your-key.pem> ec2-user@<ec2-public-ip>

# Install dependencies
sudo yum install git docker docker-compose -y

# Clone repository
git clone <your-repo-url>
cd <repo-directory>

# Build and run Airflow
docker-compose up -d --build
```

---

### 4. Airflow Configuration
- Access the Airflow UI: `http://<your-ec2-public-ip>:8080`  
- Go to **Admin → Connections** and create connections:  
  - `aws_default` → Leave blank (use EC2 IAM Role)  
  - `postgres_rds` → RDS connection details  
  - `redshift_dw` → Redshift cluster connection details  
- Enable and trigger **`sales_etl_dag`**

---

### 5. Streamlit Dashboard
```bash
# Install dependencies
pip install -r streamlit/requirements.txt

# Update app.py with Redshift credentials
nano streamlit/app.py

# Run dashboard
streamlit run streamlit/app.py
```
- Access the dashboard: `http://<your-ec2-public-ip>:8501`

---