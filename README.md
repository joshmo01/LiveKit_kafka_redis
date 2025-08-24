# Telecom Voice Architecture System

A comprehensive telecom voice call handling system that integrates SIP trunks, voice agents, workflow orchestration, and real-time event streaming for handling thousands of concurrent calls.

## 📋 Architecture Overview

The system implements the following data flow:

```
SIP Trunk → LiveKit Voice Agent → LangGraph Workflows → Kafka → Controllers → Database
                ↑                           ↑
                |                           |
          Redis Cache ← External API ← Customer Data Push
```

### Key Components

1. **SIP Trunk**: Handles voice calls from telecom network (PSTN/VoIP)
2. **LiveKit Voice Agent**: AsyncIO service for SIP/RTP processing and concurrent call handling
3. **Redis Cache**: High-performance storage for customer data and session management
4. **LangGraph**: Event-driven workflow orchestration for call flows
5. **Apache Kafka**: Message broker for event streaming and fault tolerance
6. **Controllers**: Analytics and billing event processors
7. **PostgreSQL Database**: Persistent storage for call records and history

## 🚀 Features

- **Scalable Architecture**: Handle 1000s of concurrent voice calls
- **Real-time Processing**: AsyncIO-based for high performance
- **Customer Data Management**: Redis-based caching with API endpoints
- **Workflow Orchestration**: LangGraph for complex call flow management
- **Event Streaming**: Kafka for reliable event distribution
- **Multi-language Support**: English, Hindi, Spanish, French
- **Analytics & Billing**: Real-time metrics and billing event tracking
- **RESTful API**: FastAPI-based external interfaces

## 📁 Project Structure

```
.
├── telecom_voice_system.py   # Main application code
├── requirements.txt           # Python dependencies
├── docker-compose.yml         # Infrastructure services
├── Dockerfile                 # Application container
└── README.md                 # Documentation
```

## 🛠️ Prerequisites

- Python 3.11+
- Docker and Docker Compose
- 8GB RAM minimum (for running all services)
- Ports available: 6379, 5432, 9092, 7880, 8000, 8080

## 📦 Installation

### 1. Clone or Download the Project

```bash
# Create project directory
mkdir telecom-voice-system
cd telecom-voice-system

# Copy all files to this directory
```

### 2. Install Python Dependencies (for local development)

```bash
pip install -r requirements.txt
```

### 3. Start Infrastructure Services

```bash
# Start all services using Docker Compose
docker-compose up -d

# Verify services are running
docker-compose ps
```

### 4. Initialize Database

```bash
# Create database tables
python -c "
from telecom_voice_system import Base, engine
import asyncio

async def init_db():
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

asyncio.run(init_db())
"
```

## 🏃 Running the Application

### Using Docker (Recommended)

```bash
# Build and run with Docker Compose
docker-compose up --build
```

### Local Development

```bash
# Set environment variables
export REDIS_URL=redis://localhost:6379
export DATABASE_URL=postgresql+asyncpg://user:password@localhost/telecom_db
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export LIVEKIT_URL=ws://localhost:7880

# Run the application
python telecom_voice_system.py
```

## 📡 API Endpoints

### Customer Management

#### Push Customer Data
```bash
POST /api/customer
Content-Type: application/json

{
  "mobile_number": "9876543210",
  "customer_name": "John Doe",
  "network_id": "NET001",
  "language": "en",
  "pin_code": "1234",
  "data_balance": 10.5,
  "voice_balance": 50.0,
  "audio_metadata": {}
}
```

#### Get Customer Data
```bash
GET /api/customer/{mobile_number}
```

#### Update Balance
```bash
PUT /api/customer/{mobile_number}/balance?data_balance=15.0&voice_balance=45.0
```

### System Monitoring

#### Health Check
```bash
GET /api/health
```

#### Active Calls
```bash
GET /api/calls/active
```

#### Analytics Metrics
```bash
GET /api/analytics/metrics
```

## 🔄 Workflow States

The LangGraph workflow implements the following states:

1. **Start**: Initial state, fetches customer data
2. **Authenticate**: PIN verification
3. **Main Menu**: Present service options
4. **Balance Inquiry**: Check data/voice balance
5. **Language Switch**: Change interface language
6. **End Call**: Cleanup and logging

## 📊 Event Types

Events published to Kafka topics:

- `call_started`: New call initiated
- `authentication`: Authentication attempt
- `main_menu_presented`: Menu shown to user
- `balance_inquiry`: Balance checked
- `language_switched`: Language changed
- `call_ended`: Call terminated
- `customer_data_pushed`: Customer data updated
- `balance_updated`: Balance modified

## 🔍 Monitoring

### Kafka UI

Access Kafka UI at `http://localhost:8080` to monitor:
- Topics and partitions
- Consumer groups
- Message flow
- Lag monitoring

### Application Logs

```bash
# View application logs
docker-compose logs -f telecom_app

# View specific service logs
docker-compose logs -f kafka
docker-compose logs -f redis
```

## 🧪 Testing

### Unit Tests

```bash
# Run tests
pytest tests/ -v

# Run with coverage
pytest tests/ --cov=telecom_voice_system --cov-report=html
```

### Load Testing

```python
# Example load test script
import asyncio
import aiohttp
import random

async def push_customer(session, i):
    data = {
        "mobile_number": f"98765{i:05d}",
        "customer_name": f"Customer {i}",
        "network_id": f"NET{i:03d}",
        "language": random.choice(["en", "hi", "es", "fr"]),
        "pin_code": f"{random.randint(1000, 9999)}",
        "data_balance": random.uniform(0, 100),
        "voice_balance": random.uniform(0, 200)
    }
    
    async with session.post("http://localhost:8000/api/customer", json=data) as resp:
        return await resp.json()

async def load_test(num_customers=1000):
    async with aiohttp.ClientSession() as session:
        tasks = [push_customer(session, i) for i in range(num_customers)]
        results = await asyncio.gather(*tasks)
        print(f"Pushed {len(results)} customers")

# Run load test
asyncio.run(load_test())
```

## 🔧 Configuration

### Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `REDIS_URL` | Redis connection URL | `redis://localhost:6379` |
| `DATABASE_URL` | PostgreSQL connection URL | `postgresql+asyncpg://user:password@localhost/telecom_db` |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka brokers | `localhost:9092` |
| `LIVEKIT_URL` | LiveKit server URL | `ws://localhost:7880` |
| `LIVEKIT_API_KEY` | LiveKit API key | `your-api-key` |
| `LIVEKIT_API_SECRET` | LiveKit API secret | `your-api-secret` |
| `API_PORT` | FastAPI server port | `8000` |

## 🚦 Production Deployment

### Kubernetes Deployment

Create Kubernetes manifests for production deployment:

```yaml
# telecom-deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: telecom-app
spec:
  replicas: 3
  selector:
    matchLabels:
      app: telecom-app
  template:
    metadata:
      labels:
        app: telecom-app
    spec:
      containers:
      - name: telecom-app
        image: telecom-voice-system:latest
        ports:
        - containerPort: 8000
        env:
        - name: REDIS_URL
          valueFrom:
            secretKeyRef:
              name: telecom-secrets
              key: redis-url
        # Add other environment variables
```

### Scaling Considerations

1. **Horizontal Scaling**: Deploy multiple application instances behind a load balancer
2. **Redis Cluster**: Use Redis Cluster for high availability
3. **Kafka Partitioning**: Increase partitions for higher throughput
4. **Database Pooling**: Configure connection pooling for PostgreSQL
5. **LiveKit Scaling**: Deploy multiple LiveKit nodes for call distribution

## 📈 Performance Metrics

Expected performance characteristics:

- **Concurrent Calls**: 1000+ simultaneous calls
- **API Response Time**: < 100ms p95
- **Event Processing**: < 50ms latency
- **Cache Hit Rate**: > 95%
- **System Uptime**: 99.9% availability

## 🔒 Security Considerations

1. **Authentication**: Implement JWT-based API authentication
2. **Encryption**: Use TLS for all network communications
3. **Rate Limiting**: Implement rate limiting on API endpoints
4. **Input Validation**: Strict validation on all inputs
5. **Secrets Management**: Use proper secret management tools

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Commit your changes
4. Push to the branch
5. Create a Pull Request

## 📄 License

This project is licensed under the MIT License.

## 🆘 Troubleshooting

### Common Issues

#### Redis Connection Error
```bash
# Check Redis is running
docker-compose ps redis

# Test Redis connection
redis-cli ping
```

#### Kafka Connection Issues
```bash
# Check Kafka is running
docker-compose ps kafka

# List topics
docker-compose exec kafka kafka-topics --list --bootstrap-server localhost:9092
```

#### Database Connection Error
```bash
# Check PostgreSQL is running
docker-compose ps postgres

# Test connection
docker-compose exec postgres psql -U user -d telecom_db -c "SELECT 1;"
```

## 📞 Support

For issues and questions:
- Create an issue in the repository
- Contact the development team
- Check the documentation

## 🎯 Roadmap

- [ ] WebRTC support for browser-based calls
- [ ] AI-powered voice recognition
- [ ] Real-time transcription
- [ ] Advanced analytics dashboard
- [ ] Multi-tenant support
- [ ] GraphQL API
- [ ] Prometheus metrics export
- [ ] Distributed tracing with OpenTelemetry

---

Built with ❤️ for modern telecom infrastructure