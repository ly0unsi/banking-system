# Banking System

A Spring Boot microservices project with an API gateway and separate account, payment, transaction, fraud detection, and notification services.

## Services

| Service | Local port |
| --- | ---: |
| API gateway | 8080 |
| Account | 8081 |
| Payment | 8082 |
| Transaction | 8083 |
| Fraud detection | 8084 |
| Notification | 8085 |

## Run with Docker Compose

Start Docker Desktop, then run from this directory:

```powershell
docker compose up --build
```

This starts all six services along with MySQL, Redis, and Kafka. To start one service and its declared dependencies, run `docker compose up --build <service-name>`. For example:

```powershell
docker compose up --build account-service
```

See [DOCKER.md](DOCKER.md) for service URLs, infrastructure ports, and shutdown commands.

## Run an individual service with Maven

Start the needed infrastructure containers, then run Maven in the service directory. For example:

```powershell
docker compose up -d mysql kafka
cd account-service
mvn spring-boot:run
```

When running a service outside Docker, configure it to connect to `localhost` rather than the Compose hostnames (`mysql`, `redis`, and `kafka`).
