# Run the banking system with Docker Compose

From the project root, copy `.env.example` to `.env` and adjust the MySQL password if needed. Then build and start the services:

```powershell
Copy-Item .env.example .env
docker compose up --build
```

The API gateway is available at `http://localhost:8080`. The individual services are also exposed for local development:

| Service | URL |
| --- | --- |
| API gateway | `http://localhost:8080` |
| Account | `http://localhost:8081` |
| Payment | `http://localhost:8082` |
| Transaction | `http://localhost:8083` |
| Fraud detection | `http://localhost:8084` |
| Notification | `http://localhost:8085` |

MySQL, Redis, and Kafka are available on ports `3306`, `6379`, and `9092`. Containers use the Compose service names (`mysql`, `redis`, and `kafka`) to connect internally. MySQL creates separate `accounts`, `payments`, and `transactions` databases on its first startup.

Stop the stack with `docker compose down`. To remove persisted local database, Redis, and Kafka data too, run `docker compose down -v`.
