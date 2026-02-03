# Kafka Integration Guide

This guide explains how to set up and use Kafka with Docker and a Python script (`main.py`) to enable Kafka-related functionalities. It includes instructions on configuring and starting Kafka services, ensuring `main.py` runs on every startup, and customizing ports if needed.

1. Always check the taskfusion repository on how the setup was achived with the middleware and the docker compose and docker file.
---

## Table of Contents
1. [Overview](#overview)
2. [Docker Compose Setup for Kafka](#docker-compose-setup-for-kafka)
3. [Running Kafka with Docker](#running-kafka-with-docker)
4. [Python Script (`main.py`) Execution](#python-script-mainpy-execution)
5. [Customizing Kafka Ports](#customizing-kafka-ports)
6. [Important Notes](#important-notes)

---

## Overview

Kafka is used in this application for real-time, asynchronous communication between microservices. It operates alongside a Zookeeper service and is managed through Docker. The `main.py` script must be executed at the startup of your process to initialize Kafka helpers.

---

## Docker Compose Setup for Kafka

The `docker-compose.yml` file defines the configuration for Kafka and Zookeeper services. Here's the default configuration:

```yaml
version: '3'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:latest
    network_mode: host
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
    restart: always
    pull_policy: always
    healthcheck:
      test: ["CMD", "nc", "-z", "localhost", "2181"]
      interval: 30s
      timeout: 10s
      retries: 3
      start_period: 10s

  kafka:
    image: confluentinc/cp-kafka:latest
    network_mode: host
    depends_on:
      zookeeper:
        condition: service_healthy
    environment:
      KAFKA_ZOOKEEPER_CONNECT: localhost:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
    restart: always
    pull_policy: always
    healthcheck:
      test: ["CMD", "nc", "localhost", "9092"]
      interval: 30s
      timeout: 10s
      retries: 3
      start_period: 10s
```

### Key Points:
- **Zookeeper** is required for Kafka to manage its distributed processes.
- **Health checks** ensure that the services are running and accessible.
- **Restart policies** keep the services operational in case of unexpected failures.

---

## Running Kafka with Docker

1. **Navigate to the Kafka Directory**:
   ```bash
   cd kafka/Kafka_microservice_test
   ```

2. **Start Kafka and Zookeeper**:
   Run the following command to start Kafka and Zookeeper services in the background:
   ```bash
   docker-compose up -d
   ```

3. **Verify Services**:
   Check the status of running services:
   ```bash
   docker ps
   ```
   Ensure both `zookeeper` and `kafka` containers are up and healthy.

---

## Python Script (`main.py`) Execution

The `main.py` script contains helper functions and configurations needed to integrate Kafka with your application. Ensure this script runs every time the process starts.
1. **Install Requirements***:
  ```bash
  pip install -r requirements.txt
  ```
2. **Update the .env file to include the follwoing according to your setup**:
First update the Module name and url the producer is running in
   ```env
   MODULE_NAME_VALUE=<name of the module>
   BROKER_URL=<Url the producer is running in>
   ```
3. **Run the Script Manually**:
   ```bash
   python main.py
   ```

4. **Automate Script Execution**:
   Modify your `manage.py` or server startup script to include the following line:
   ```python
   os.system("python /path/to/kafka/Kafka_microservice_test/main.py")
   ```
   This ensures that `main.py` executes automatically whenever the application starts.

---
## Python Script (`monitor.py`) Execution for the listener and creating account
this listens on the data.json and creates accounts for user once they are consumded so its cretical if to keep the system up to speed.
Change the Api request in monitor.py
1. **Run the Script Manually**:
   ```bash
   python kafka_consumer/monitor.py
   ```

2. **Automate Script Execution**:
   Modify your `manage.py` or server startup script to include the following line:
   ```python
   os.system("python /path/to/kafka/Kafka_microservice_test/kafka_consumer/monitor.py")
   ```
   This ensures that `main.py` executes automatically whenever the application starts.

---
### the creating account for the Api
the API which it sends request to create an account so as to associate the account to the main microservice system:
```python
# models.py
class Account_microservice(models.Model):
    unique_code = models.CharField(max_length=100,null=True, help_text= 'Account from Microservice',blank=True,unique=True)

class email_detail( models.Model): # The Main Account.
    email_code = models.CharField(max_length=25, unique=True,primary_key=True,editable=False)

# serializers.py
class AccountMicroserviceSerializer(serializers.ModelSerializer):
    class Meta:
        model =Account_microservice
        fields =  '__all__'

class emaildetailSerializer(serializers.ModelSerializer):
    class Meta:
        model =email_detail
        fields =  '__all__'
       
class AccountMicroserviceSerializer_nested(serializers.ModelSerializer):
    account = emaildetailSerializer(many=True, read_only=True)
    class Meta:
        model =Account_microservice
        fields =  '__all__'

# views.py
class AccountMicroserviceCreateView(generics.ListCreateAPIView):
    parser_classes = (JSONParser, MultiPartParser, FormParser)
    queryset = Account_microservice.objects.all()
    serializer_class = AccountMicroserviceSerializer
    #permission_classes = [IsAuthenticated]


class AccountMicroserviceRetrieveUpdateDestroyView(generics.RetrieveAPIView):
    parser_classes = (JSONParser, MultiPartParser, FormParser)
    queryset = Account_microservice.objects.all()
    serializer_class = AccountMicroserviceSerializer_nested
    #permission_classes = [IsAuthenticated]
    lookup_field = 'unique_code'
  
# urls.py
    path('account/', views.AccountMicroserviceCreateView.as_view(), name ='Create & view account settings entry'),# Post request.
    path('account/<str:unique_code>', views.AccountMicroserviceRetrieveUpdateDestroyView.as_view(), name ='Updating account settings entry - Account_microservice is the email code'),

#the json payload
for the Post: {"unique_code": unique_code}
---

## Customizing Kafka Ports

If you need to change the Kafka port (default: `9092`), update the `KAFKA_ADVERTISED_LISTENERS` in the `docker-compose.yml` file:
```yaml
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://<desired_host>:<desired_port>
```
For example:
```yaml
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9093
```

After modifying the port:
1. Rebuild and restart the Docker containers:
   ```bash
   docker-compose down
   docker-compose up -d
   ```
2. Update any client applications to connect to the new port.

---

## Important Notes

1. **Health Checks**:
   Kafka and Zookeeper include health checks to ensure readiness before dependencies start. Wait for these services to become healthy before running `main.py`.

2. **Persistent Storage**:
   If required, configure volume mounts in `docker-compose.yml` to retain Kafka logs and Zookeeper data across container restarts.

3. **Environment-Specific Configurations**:
   Adjust `docker-compose.yml` as needed for production environments (e.g., using separate networks, securing access).

4. **Authentication and Security**:
   Use SASL/SSL for Kafka in production to secure communication between producers, consumers, and brokers.

---

By following this guide, Kafka will seamlessly integrate with your application, and its services will be available every time the system starts.