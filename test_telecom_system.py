"""
Test suite for Telecom Voice Architecture System
"""

import pytest
import asyncio
import json
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch
from fastapi.testclient import TestClient

# Import modules from main application
from telecom_voice_system import (
    app,
    CustomerData,
    CallEvent,
    CallState,
    RedisManager,
    KafkaManager,
    TelecomWorkflow,
    LiveKitVoiceAgent,
    Language
)


# ================== Fixtures ==================
@pytest.fixture
def test_client():
    """Create test client for FastAPI app"""
    return TestClient(app)


@pytest.fixture
async def mock_redis_manager():
    """Create mock Redis manager"""
    manager = RedisManager("redis://localhost:6379")
    manager.redis_client = AsyncMock()
    return manager


@pytest.fixture
async def mock_kafka_manager():
    """Create mock Kafka manager"""
    manager = KafkaManager("localhost:9092")
    manager.producer = AsyncMock()
    manager.consumer = AsyncMock()
    return manager


@pytest.fixture
def sample_customer_data():
    """Sample customer data for testing"""
    return CustomerData(
        mobile_number="9876543210",
        customer_name="Test User",
        network_id="NET001",
        language=Language.ENGLISH,
        pin_code="1234",
        data_balance=50.0,
        voice_balance=100.0,
        audio_metadata={"test": "data"}
    )


@pytest.fixture
def sample_call_state():
    """Sample call state for testing"""
    return CallState(
        mobile_number="9876543210",
        current_node="start",
        language="en",
        customer_data={
            "mobile_number": "9876543210",
            "customer_name": "Test User",
            "data_balance": 50.0,
            "voice_balance": 100.0
        }
    )


# ================== Unit Tests ==================

class TestCustomerData:
    """Test CustomerData model"""
    
    def test_valid_customer_data(self, sample_customer_data):
        """Test valid customer data creation"""
        assert sample_customer_data.mobile_number == "9876543210"
        assert sample_customer_data.language == Language.ENGLISH
        assert sample_customer_data.data_balance == 50.0
    
    def test_invalid_mobile_number(self):
        """Test invalid mobile number validation"""
        with pytest.raises(ValueError):
            CustomerData(
                mobile_number="invalid",
                customer_name="Test",
                network_id="NET001",
                language=Language.ENGLISH,
                pin_code="1234",
                data_balance=50.0,
                voice_balance=100.0
            )


class TestCallEvent:
    """Test CallEvent model"""
    
    def test_call_event_creation(self):
        """Test CallEvent creation and JSON conversion"""
        event = CallEvent(
            event_type="test_event",
            mobile_number="9876543210",
            timestamp=datetime.utcnow(),
            data={"key": "value"}
        )
        
        json_str = event.to_json()
        parsed = json.loads(json_str)
        
        assert parsed["event_type"] == "test_event"
        assert parsed["mobile_number"] == "9876543210"
        assert "timestamp" in parsed


class TestRedisManager:
    """Test Redis Manager operations"""
    
    @pytest.mark.asyncio
    async def test_store_customer_data(self, mock_redis_manager, sample_customer_data):
        """Test storing customer data in Redis"""
        mock_redis_manager.redis_client.set.return_value = True
        mock_redis_manager.redis_client.hset.return_value = True
        
        result = await mock_redis_manager.store_customer_data(sample_customer_data)
        
        assert result is True
        mock_redis_manager.redis_client.set.assert_called_once()
        mock_redis_manager.redis_client.hset.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_get_customer_data(self, mock_redis_manager):
        """Test retrieving customer data from Redis"""
        test_data = {"mobile_number": "9876543210", "customer_name": "Test User"}
        mock_redis_manager.redis_client.get.return_value = json.dumps(test_data)
        
        result = await mock_redis_manager.get_customer_data("9876543210")
        
        assert result == test_data
        mock_redis_manager.redis_client.get.assert_called_once_with("customer:9876543210")
    
    @pytest.mark.asyncio
    async def test_update_balance(self, mock_redis_manager):
        """Test updating customer balance"""
        await mock_redis_manager.update_balance(
            "9876543210",
            data_balance=60.0,
            voice_balance=90.0
        )
        
        assert mock_redis_manager.redis_client.hset.call_count == 2


class TestKafkaManager:
    """Test Kafka Manager operations"""
    
    @pytest.mark.asyncio
    async def test_send_event(self, mock_kafka_manager):
        """Test sending event to Kafka"""
        event = CallEvent(
            event_type="test",
            mobile_number="9876543210",
            timestamp=datetime.utcnow(),
            data={}
        )
        
        await mock_kafka_manager.send_event("test_topic", event)
        
        mock_kafka_manager.producer.send.assert_called_once()


class TestTelecomWorkflow:
    """Test Telecom Workflow"""
    
    @pytest.mark.asyncio
    async def test_start_node(self, mock_redis_manager, mock_kafka_manager):
        """Test workflow start node"""
        workflow = TelecomWorkflow(mock_redis_manager, mock_kafka_manager)
        
        mock_redis_manager.get_customer_data.return_value = {
            "mobile_number": "9876543210",
            "language": "en",
            "customer_name": "Test User"
        }
        
        state = CallState(mobile_number="9876543210")
        result = await workflow.start_node(state)
        
        assert result.customer_data is not None
        assert result.language == "en"
        assert result.current_node == "authenticate"
    
    @pytest.mark.asyncio
    async def test_authenticate_node(self, mock_redis_manager, mock_kafka_manager, sample_call_state):
        """Test authentication node"""
        workflow = TelecomWorkflow(mock_redis_manager, mock_kafka_manager)
        
        result = await workflow.authenticate_node(sample_call_state)
        
        assert result.current_node == "main_menu"
        mock_kafka_manager.send_event.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_balance_inquiry_node(self, mock_redis_manager, mock_kafka_manager, sample_call_state):
        """Test balance inquiry node"""
        workflow = TelecomWorkflow(mock_redis_manager, mock_kafka_manager)
        sample_call_state.balance_inquiry = True
        
        result = await workflow.balance_inquiry_node(sample_call_state)
        
        assert result.balance_inquiry is False
        assert result.current_node == "main_menu"
        mock_kafka_manager.send_event.assert_called_once()


class TestLiveKitVoiceAgent:
    """Test LiveKit Voice Agent"""
    
    @pytest.mark.asyncio
    async def test_get_active_calls(self, mock_redis_manager):
        """Test getting active calls"""
        workflow = AsyncMock()
        agent = LiveKitVoiceAgent(mock_redis_manager, workflow)
        
        # Add mock active call
        agent.active_calls["9876543210"] = {
            "participant": MagicMock(),
            "room": MagicMock(),
            "start_time": datetime.utcnow()
        }
        
        active_calls = await agent.get_active_calls()
        
        assert len(active_calls) == 1
        assert active_calls[0]["mobile_number"] == "9876543210"


# ================== Integration Tests ==================

class TestAPIEndpoints:
    """Test API endpoints"""
    
    @patch('telecom_voice_system.redis_manager')
    def test_health_check(self, mock_redis, test_client):
        """Test health check endpoint"""
        response = test_client.get("/api/health")
        
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "healthy"
        assert "timestamp" in data
    
    @patch('telecom_voice_system.redis_manager')
    @pytest.mark.asyncio
    async def test_push_customer_data(self, mock_redis, test_client, sample_customer_data):
        """Test customer data push endpoint"""
        mock_redis.store_customer_data = AsyncMock(return_value=True)
        
        response = test_client.post(
            "/api/customer",
            json=sample_customer_data.dict()
        )
        
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "success"
    
    @patch('telecom_voice_system.redis_manager')
    @pytest.mark.asyncio
    async def test_get_customer_data(self, mock_redis, test_client):
        """Test get customer data endpoint"""
        mock_redis.get_customer_data = AsyncMock(
            return_value={"mobile_number": "9876543210", "customer_name": "Test User"}
        )
        
        response = test_client.get("/api/customer/9876543210")
        
        assert response.status_code == 200
        data = response.json()
        assert data["mobile_number"] == "9876543210"
    
    @patch('telecom_voice_system.redis_manager')
    @pytest.mark.asyncio
    async def test_update_balance(self, mock_redis, test_client):
        """Test update balance endpoint"""
        mock_redis.update_balance = AsyncMock()
        
        response = test_client.put(
            "/api/customer/9876543210/balance?data_balance=75.0&voice_balance=125.0"
        )
        
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "success"


# ================== Load Tests ==================

class TestLoadPerformance:
    """Test system under load"""
    
    @pytest.mark.asyncio
    async def test_concurrent_customer_push(self, mock_redis_manager):
        """Test concurrent customer data pushes"""
        tasks = []
        for i in range(100):
            customer = CustomerData(
                mobile_number=f"98765{i:05d}",
                customer_name=f"User {i}",
                network_id=f"NET{i:03d}",
                language=Language.ENGLISH,
                pin_code="1234",
                data_balance=50.0,
                voice_balance=100.0
            )
            tasks.append(mock_redis_manager.store_customer_data(customer))
        
        results = await asyncio.gather(*tasks)
        assert all(results)
    
    @pytest.mark.asyncio
    async def test_workflow_execution_performance(self, mock_redis_manager, mock_kafka_manager):
        """Test workflow execution performance"""
        workflow = TelecomWorkflow(mock_redis_manager, mock_kafka_manager)
        
        mock_redis_manager.get_customer_data.return_value = {
            "mobile_number": "9876543210",
            "language": "en"
        }
        
        start_time = datetime.utcnow()
        
        tasks = []
        for i in range(50):
            state = CallState(mobile_number=f"98765{i:05d}")
            tasks.append(workflow.execute(state))
        
        await asyncio.gather(*tasks)
        
        duration = (datetime.utcnow() - start_time).total_seconds()
        assert duration < 10  # Should complete within 10 seconds


# ================== Run Tests ==================

if __name__ == "__main__":
    # Run all tests
    pytest.main([__file__, "-v", "--tb=short"])