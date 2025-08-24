# Makefile for Telecom Voice Architecture System

.PHONY: help install run test clean docker-up docker-down docker-logs setup-dev

# Default target
help:
	@echo "Telecom Voice Architecture System - Available Commands:"
	@echo "================================================================"
	@echo "  make install       - Install Python dependencies"
	@echo "  make setup-dev     - Setup complete development environment"
	@echo "  make run          - Run the application locally"
	@echo "  make test         - Run test suite"
	@echo "  make test-cov     - Run tests with coverage report"
	@echo "  make lint         - Run code linting"
	@echo "  make format       - Format code with black"
	@echo "  make docker-up    - Start all services with Docker Compose"
	@echo "  make docker-down  - Stop all Docker services"
	@echo "  make docker-logs  - View Docker logs"
	@echo "  make docker-build - Build Docker images"
	@echo "  make clean        - Clean up generated files and caches"
	@echo "  make db-init      - Initialize database tables"
	@echo "  make db-migrate   - Run database migrations"
	@echo "  make kafka-topics - Create Kafka topics"
	@echo "  make load-test    - Run load testing"
	@echo "================================================================"

# Install dependencies
install:
	pip install -r requirements.txt
	@echo "✅ Dependencies installed successfully"

# Setup development environment
setup-dev: install
	cp .env.example .env
	@echo "✅ Development environment setup complete"
	@echo "📝 Please update .env with your configuration"

# Run the application
run:
	python telecom_voice_system.py

# Run tests
test:
	pytest test_telecom_system.py -v

# Run tests with coverage
test-cov:
	pytest test_telecom_system.py --cov=telecom_voice_system --cov-report=html --cov-report=term
	@echo "📊 Coverage report generated in htmlcov/index.html"

# Run linting
lint:
	flake8 telecom_voice_system.py --max-line-length=120
	mypy telecom_voice_system.py

# Format code
format:
	black telecom_voice_system.py test_telecom_system.py

# Docker commands
docker-up:
	docker-compose up -d
	@echo "✅ All services started"
	@echo "📡 API: http://localhost:8000"
	@echo "📊 Kafka UI: http://localhost:8080"

docker-down:
	docker-compose down
	@echo "✅ All services stopped"

docker-logs:
	docker-compose logs -f

docker-build:
	docker-compose build
	@echo "✅ Docker images built"

docker-restart: docker-down docker-up

# Database initialization
db-init:
	@echo "Initializing database..."
	python -c "from telecom_voice_system import Base, engine; \
	          import asyncio; \
	          async def init(): \
	              async with engine.begin() as conn: \
	                  await conn.run_sync(Base.metadata.create_all); \
	          asyncio.run(init())"
	@echo "✅ Database initialized"

# Create Kafka topics
kafka-topics:
	@echo "Creating Kafka topics..."
	docker-compose exec kafka kafka-topics --create --topic call_events --partitions 10 --replication-factor 1 --bootstrap-server localhost:9092 --if-not-exists
	docker-compose exec kafka kafka-topics --create --topic customer_updates --partitions 5 --replication-factor 1 --bootstrap-server localhost:9092 --if-not-exists
	docker-compose exec kafka kafka-topics --create --topic billing_events --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092 --if-not-exists
	@echo "✅ Kafka topics created"

# Load testing
load-test:
	@echo "Running load test..."
	python -c "import asyncio; \
	          import aiohttp; \
	          import random; \
	          async def test(): \
	              async with aiohttp.ClientSession() as session: \
	                  for i in range(100): \
	                      data = { \
	                          'mobile_number': f'98765{i:05d}', \
	                          'customer_name': f'LoadTest User {i}', \
	                          'network_id': f'NET{i:03d}', \
	                          'language': 'en', \
	                          'pin_code': '1234', \
	                          'data_balance': random.uniform(0, 100), \
	                          'voice_balance': random.uniform(0, 200) \
	                      }; \
	                      async with session.post('http://localhost:8000/api/customer', json=data) as resp: \
	                          print(f'Customer {i}: {resp.status}'); \
	          asyncio.run(test())"
	@echo "✅ Load test completed"

# Clean up
clean:
	find . -type f -name "*.pyc" -delete
	find . -type d -name "__pycache__" -delete
	find . -type d -name ".pytest_cache" -exec rm -rf {} +
	find . -type d -name "htmlcov" -exec rm -rf {} +
	find . -type f -name ".coverage" -delete
	@echo "✅ Cleanup complete"

# Development workflow shortcuts
dev: docker-up db-init kafka-topics
	@echo "✅ Development environment ready"
	@echo "🚀 Run 'make run' to start the application"

stop: docker-down clean
	@echo "✅ Everything stopped and cleaned"

# Monitor services
monitor:
	@echo "Service Status:"
	@echo "---------------"
	@curl -s http://localhost:8000/api/health | python -m json.tool || echo "❌ API not responding"
	@redis-cli ping > /dev/null 2>&1 && echo "✅ Redis: Running" || echo "❌ Redis: Not running"
	@pg_isready -h localhost -p 5432 > /dev/null 2>&1 && echo "✅ PostgreSQL: Running" || echo "❌ PostgreSQL: Not running"
	@curl -s http://localhost:8080 > /dev/null 2>&1 && echo "✅ Kafka UI: Running" || echo "❌ Kafka UI: Not running"

# Quick restart of application only
restart-app:
	docker-compose restart telecom_app
	docker-compose logs -f telecom_app