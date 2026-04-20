FROM bitnamilegacy/spark:3.5

USER root

# Install required system packages
RUN apt-get update && apt-get install -y python3-pip

# Create a proper named user (fixes the null username issue)
RUN useradd -m -u 1001 -s /bin/bash sparkuser && \
    chown -R sparkuser:sparkuser /opt/bitnami/spark

# Copy requirements and install Python libraries
COPY requirements.txt /opt/bitnami/spark/requirements.txt
RUN pip3 install --no-cache-dir -r /opt/bitnami/spark/requirements.txt

USER sparkuser
