FROM python:3.11-slim

WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y \
    gcc \
    g++ \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements first for better caching
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY telecom_voice_system.py .

# Create non-root user
RUN useradd -m -u 1000 telecom && chown -R telecom:telecom /app
USER telecom

# Run the application
CMD ["python", "telecom_voice_system.py"]