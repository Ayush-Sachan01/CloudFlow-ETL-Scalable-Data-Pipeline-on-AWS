# Using the official Airflow image as a base
FROM apache/airflow:2.8.1-python3.9

# Switch to root user to install dependencies
USER root

# Install any system-level dependencies if needed (e.g., build-essential for compiling)
# RUN apt-get update && apt-get install -y --no-install-recommends \
#     build-essential \
#     && apt-get clean && rm -rf /var/lib/apt/lists/*

# Switch back to the airflow user
USER airflow

# Copy the requirements file
COPY requirements.txt .

# Install Python dependencies from requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
