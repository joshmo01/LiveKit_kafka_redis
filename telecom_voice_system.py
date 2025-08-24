
# ================== LiveKit Voice Agent ==================
class LiveKitVoiceAgent:
    """LiveKit Voice Agent for handling SIP calls"""
    
    def __init__(self, redis_manager: RedisManager, workflow: TelecomWorkflow):
        self.redis_manager = redis_manager
        self.workflow = workflow
        self.active_calls = {}
        self.room = None
        
    async def handle_sip_call(self, participant: rtc.Participant, room: rtc.Room):
        """Handle incoming SIP call from telecom network"""
        try:
            # Extract mobile number from participant metadata
            mobile_number = participant.metadata.get('mobile_number', '')
            
            if not mobile_number:
                logger.error("No mobile number in participant metadata")
                return
            
            logger.info(f"Handling SIP call from {mobile_number}")
            
            # Store call in active calls
            self.active_calls[mobile_number] = {
                'participant': participant,
                'room': room,
                'start_time': datetime.utcnow()
            }
            
            # Fetch customer data from Redis
            customer_data = await self.redis_manager.get_customer_data(mobile_number)
            
            if not customer_data:
                # Play error message and disconnect
                await self._play_audio_message(room, "Customer not found")
                await self._disconnect_call(mobile_number)
                return
            
            # Create initial state for workflow
            initial_state = CallState(
                mobile_number=mobile_number,
                customer_data=customer_data,
                language=customer_data.get('language', 'en')
            )
            
            # Execute workflow
            final_state = await self.workflow.execute(initial_state)
            
            # Log call completion
            await self._log_call_completion(mobile_number, final_state)
            
        except Exception as e:
            logger.error(f"Error handling SIP call: {e}")
            await self._disconnect_call(mobile_number)
    
    async def _play_audio_message(self, room: rtc.Room, message: str):
        """Play audio message to caller"""
        # In real implementation, this would use TTS or pre-recorded audio
        logger.info(f"Playing message: {message}")
        # This would interact with LiveKit's audio APIs
        pass
    
    async def _disconnect_call(self, mobile_number: str):
        """Disconnect the call"""
        if mobile_number in self.active_calls:
            call_info = self.active_calls[mobile_number]
            # In real implementation, disconnect from LiveKit room
            del self.active_calls[mobile_number]
            logger.info(f"Disconnected call from {mobile_number}")
    
    async def _log_call_completion(self, mobile_number: str, final_state: CallState):
        """Log call completion to database"""
        if mobile_number in self.active_calls:
            call_info = self.active_calls[mobile_number]
            duration = (datetime.utcnow() - call_info['start_time']).total_seconds()
            
            # Create call record (would be saved to database)
            call_record = {
                'mobile_number': mobile_number,
                'customer_name': final_state.customer_data.get('customer_name', ''),
                'call_start': call_info['start_time'],
                'call_end': datetime.utcnow(),
                'duration_seconds': duration,
                'language': final_state.language,
                'workflow_nodes': json.dumps(final_state.call_events),
                'final_status': final_state.current_node
            }
            
            logger.info(f"Call completed: {call_record}")
            
            # Remove from active calls
            del self.active_calls[mobile_number]
    
    async def get_active_calls(self) -> List[Dict]:
        """Get list of active calls"""
        return [
            {
                'mobile_number': mobile,
                'start_time': info['start_time'].isoformat(),
                'duration': (datetime.utcnow() - info['start_time']).total_seconds()
            }
            for mobile, info in self.active_calls.items()
        ]

# ================== Controllers ==================
class AnalyticsController:
    """Controller for call analytics"""
    
    def __init__(self, kafka_manager: KafkaManager, db_engine):
        self.kafka_manager = kafka_manager
        self.db_engine = db_engine
        self.metrics = {
            'total_calls': 0,
            'successful_authentications': 0,
            'balance_inquiries': 0,
            'language_switches': 0,
            'average_call_duration': 0
        }
    
    async def process_events(self):
        """Process events from Kafka for analytics"""
        await self.kafka_manager.start_consumer(['call_events'], 'analytics_group')
        
        async for event in self.kafka_manager.consume_events():
            await self._update_metrics(event)
            await self._store_event(event)
    
    async def _update_metrics(self, event: Dict):
        """Update metrics based on event"""
        event_type = event.get('event_type')
        
        if event_type == 'call_started':
            self.metrics['total_calls'] += 1
        elif event_type == 'authentication' and event.get('data', {}).get('authenticated'):
            self.metrics['successful_authentications'] += 1
        elif event_type == 'balance_inquiry':
            self.metrics['balance_inquiries'] += 1
        elif event_type == 'language_switched':
            self.metrics['language_switches'] += 1
        
        logger.info(f"Updated metrics: {self.metrics}")
    
    async def _store_event(self, event: Dict):
        """Store event in database"""
        # In real implementation, store in database
        logger.info(f"Storing event: {event}")
    
    async def get_metrics(self) -> Dict:
        """Get current metrics"""
        return self.metrics

class BillingController:
    """Controller for billing events"""
    
    def __init__(self, kafka_manager: KafkaManager):
        self.kafka_manager = kafka_manager
        self.billing_events = []
    
    async def process_billing_events(self):
        """Process billing-related events"""
        await self.kafka_manager.start_consumer(['call_events'], 'billing_group')
        
        async for event in self.kafka_manager.consume_events():
            if event.get('event_type') == 'call_ended':
                await self._create_billing_record(event)
    
    async def _create_billing_record(self, event: Dict):
        """Create billing record for completed call"""
        billing_record = {
            'mobile_number': event.get('mobile_number'),
            'timestamp': event.get('timestamp'),
            'billable': True,
            'amount': 0.10  # Example: 10 cents per call
        }
        
        self.billing_events.append(billing_record)
        logger.info(f"Created billing record: {billing_record}")

# ================== FastAPI Application ==================
app = FastAPI(title="Telecom Voice Architecture System")

# Initialize managers
redis_manager = RedisManager(Config.REDIS_URL)
kafka_manager = KafkaManager(Config.KAFKA_BOOTSTRAP_SERVERS)
workflow = TelecomWorkflow(redis_manager, kafka_manager)
voice_agent = LiveKitVoiceAgent(redis_manager, workflow)

# Initialize database
engine = create_async_engine(Config.DATABASE_URL)

# Initialize controllers
analytics_controller = AnalyticsController(kafka_manager, engine)
billing_controller = BillingController(kafka_manager)

# ================== API Endpoints ==================
@app.on_event("startup")
async def startup_event():
    """Initialize connections on startup"""
    await redis_manager.connect()
    await kafka_manager.start_producer()
    
    # Start background tasks for controllers
    asyncio.create_task(analytics_controller.process_events())
    asyncio.create_task(billing_controller.process_billing_events())
    
    logger.info("Application started successfully")

@app.on_event("shutdown")
async def shutdown_event():
    """Clean up connections on shutdown"""
    await redis_manager.close()
    await kafka_manager.close()
    await engine.dispose()
    
    logger.info("Application shut down")

@app.post("/api/customer", response_model=Dict[str, str])
async def push_customer_data(customer: CustomerData, background_tasks: BackgroundTasks):
    """
    External API endpoint to push customer data to Redis cache
    """
    try:
        # Store in Redis
        success = await redis_manager.store_customer_data(customer)
        
        if not success:
            raise HTTPException(status_code=500, detail="Failed to store customer data")
        
        # Send event to Kafka
        background_tasks.add_task(
            kafka_manager.send_event,
            "customer_updates",
            CallEvent(
                event_type="customer_data_pushed",
                mobile_number=customer.mobile_number,
                timestamp=datetime.utcnow(),
                data=customer.dict()
            )
        )
        
        return {
            "status": "success",
            "message": f"Customer data stored for {customer.mobile_number}"
        }
    
    except Exception as e:
        logger.error(f"Error in push_customer_data: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.put("/api/customer/{mobile_number}/balance")
async def update_customer_balance(
    mobile_number: str,
    data_balance: Optional[float] = None,
    voice_balance: Optional[float] = None
):
    """
    Update customer balance in Redis
    """
    try:
        await redis_manager.update_balance(mobile_number, data_balance, voice_balance)
        
        # Send event to Kafka
        await kafka_manager.send_event(
            "customer_updates",
            CallEvent(
                event_type="balance_updated",
                mobile_number=mobile_number,
                timestamp=datetime.utcnow(),
                data={
                    "data_balance": data_balance,
                    "voice_balance": voice_balance
                }
            )
        )
        
        return {
            "status": "success",
            "message": f"Balance updated for {mobile_number}"
        }
    
    except Exception as e:
        logger.error(f"Error updating balance: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/customer/{mobile_number}")
async def get_customer_data(mobile_number: str):
    """
    Retrieve customer data from Redis
    """
    try:
        data = await redis_manager.get_customer_data(mobile_number)
        
        if not data:
            raise HTTPException(status_code=404, detail="Customer not found")
        
        return data
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error retrieving customer data: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/calls/active")
async def get_active_calls():
    """
    Get list of active calls
    """
    try:
        active_calls = await voice_agent.get_active_calls()
        return {
            "count": len(active_calls),
            "calls": active_calls
        }
    except Exception as e:
        logger.error(f"Error getting active calls: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/analytics/metrics")
async def get_analytics_metrics():
    """
    Get analytics metrics
    """
    try:
        metrics = await analytics_controller.get_metrics()
        return metrics
    except Exception as e:
        logger.error(f"Error getting metrics: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/health")
async def health_check():
    """
    Health check endpoint
    """
    return {
        "status": "healthy",
        "timestamp": datetime.utcnow().isoformat(),
        "services": {
            "redis": "connected" if redis_manager.redis_client else "disconnected",
            "kafka": "connected" if kafka_manager.producer else "disconnected"
        }
    }

# ================== Main Application Runner ==================
async def main():
    """Main application runner"""
    logger.info("Starting Telecom Voice Architecture System")
    
    # Run the FastAPI application
    config = uvicorn.Config(
        app=app,
        host="0.0.0.0",
        port=Config.API_PORT,
        log_level="info",
        reload=False
    )
    server = uvicorn.Server(config)
    await server.serve()

if __name__ == "__main__":
    # Run the application
    asyncio.run(main())