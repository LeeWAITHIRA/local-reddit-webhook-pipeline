# local-reddit-webhook-pipeline
A lightweight local backend pipeline utilizing Redis queues and webhooks to process structured data streams for educational purposes.
# Reddit Webhook Pipeline & Data Consumer

An educational, non-commercial backend architecture designed to learn data ingestion, queue management, and webhook distribution. This project processes public data streams locally to understand how high-throughput messaging pipelines operate.

## 🛠️ Project Architecture
The system operates entirely on local hardware for development and testing purposes:
1. **Data Ingestion:** Monitors specified public data streams using a script client.
2. **Message Queue:** Enqueues raw payloads into a local **Redis** server to manage rate limits and prevent data loss.
3. **Worker Daemon:** Processes jobs from the Redis queue asynchronously.
4. **Webhook Delivery:** Dispatches structured JSON payloads to a verified local or remote webhook endpoint.

---

## ⚙️ Infrastructure & Environment Configuration

The application is configured using local environment variables. Sensitive credentials are kept out of source control via `.gitignore`.

```env
# REDDIT DATA STREAM (Educational Script Access)
REDDIT_CLIENT_ID=your_client_id_here
REDDIT_CLIENT_SECRET=your_client_secret_here

# LOCAL INGESTION ENDPOINT
WEBHOOK_URL=http://localhost:8080/webhook
WEBHOOK_SECRET=your_local_secure_validation_string

# BACKEND QUEUE
REDIS_HOST=127.0.0.1
REDIS_PORT=6379
LOG_LEVEL=INFO
