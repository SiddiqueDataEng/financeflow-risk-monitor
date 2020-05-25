"""
Kafka Consumer for Real-time Financial Data Processing
Handles high-throughput transaction streams
"""

import json
import logging
from typing import Dict, List, Any, Callable
from kafka import KafkaConsumer
from kafka.errors import KafkaError
import threading
import time
from datetime import datetime

class FinancialKafkaConsumer:
    """Kafka consumer for financial transaction streams"""
    
    def __init__(self, bootstrap_servers: str = 'kafka:29092',
                 group_id: str = 'financial-risk-processor'):
        self.bootstrap_servers = bootstrap_servers
        self.group_id = group_id
        
        # Setup logging
        logging.basicConfig(level=logging.INFO)
        self.logger = logging.getLogger(__name__)
        
        # Consumer configuration
        self.consumer_config = {
            'bootstrap_servers': bootstrap_servers,
            'group_id': group_id,
            'auto_offset_reset': 'latest',
            'enable_auto_commit': True,
            'auto_commit_interval_ms': 1000,
            'value_deserializer': lambda m: json.loads(m.decode('utf-8')),
            'key_deserializer': lambda m: m.decode('utf-8') if m else None,
            'max_poll_records': 500,
            'session_timeout_ms': 30000,
            'heartbeat_interval_ms': 3000
        }
        
        self.consumer = None
        self.running = False
        self.processing_threads = []
    
    def create_consumer(self, topics: List[str]) -> None:
        """Create Kafka consumer for specified topics"""
        try:
            self.consumer = KafkaConsumer(*topics, **self.consumer_config)
            self.logger.info(f"Created Kafka consumer for topics: {topics}")
        except Exception as e:
            self.logger.error(f"Error creating Kafka consumer: {str(e)}")
            raise
    
    def start_consuming(self, topics: List[str], 
                       message_handler: Callable[[str, Dict[str, Any]], None],
                       num_threads: int = 4) -> None:
        """Start consuming messages with multiple processing threads"""
        try:
            self.create_consumer(topics)
            self.running = True
            
            # Start processing threads
            for i in range(num_threads):
                thread = threading.Thread(
                    target=self._process_messages,
                    args=(message_handler, f"processor-{i}"),
                    daemon=True
                )
                thread.start()
                self.processing_threads.append(thread)
            
            self.logger.info(f"Started {num_threads} processing threads")
            
            # Main consumption loop
            self._consume_loop()
            
        except Exception as e:
            self.logger.error(f"Error in consumption loop: {str(e)}")
            raise
    
    def _consume_loop(self) -> None:
        """Main message consumption loop"""
        try:
            while self.running:
                message_batch = self.consumer.poll(timeout_ms=1000)
                
                if message_batch:
                    for topic_partition, messages in message_batch.items():
                        for message in messages:
                            try:
                                # Add message to processing queue
                                self._queue_message_for_processing(
                                    topic_partition.topic,
                                    message.key,
                                    message.value,
                                    message.offset,
                                    message.timestamp
                                )
                            except Exception as e:
                                self.logger.error(f"Error processing message: {str(e)}")
                                continue
                
        except KeyboardInterrupt:
            self.logger.info("Received interrupt signal, stopping consumer...")
        except Exception as e:
            self.logger.error(f"Error in consume loop: {str(e)}")
        finally:
            self.stop_consuming()
    
    def _queue_message_for_processing(self, topic: str, key: str, value: Dict[str, Any],
                                    offset: int, timestamp: int) -> None:
        """Queue message for processing (simplified - in production use proper queue)"""
        # In production, this would use a proper message queue like Redis or RabbitMQ
        # For now, we'll process directly
        self._process_single_message(topic, key, value, offset, timestamp)
    
    def _process_single_message(self, topic: str, key: str, value: Dict[str, Any],
                              offset: int, timestamp: int) -> None:
        """Process a single message"""
        try:
            # Add metadata to message
            enriched_message = {
                **value,
                '_kafka_metadata': {
                    'topic': topic,
                    'key': key,
                    'offset': offset,
                    'timestamp': timestamp,
                    'processed_at': datetime.now().isoformat()
                }
            }
            
            # Route message based on topic
            if topic == 'transactions':
                self._process_transaction_message(enriched_message)
            elif topic == 'account-updates':
                self._process_account_update_message(enriched_message)
            elif topic == 'fraud-alerts':
                self._process_fraud_alert_message(enriched_message)
            else:
                self.logger.warning(f"Unknown topic: {topic}")
                
        except Exception as e:
            self.logger.error(f"Error processing message from topic {topic}: {str(e)}")
    
    def _process_transaction_message(self, message: Dict[str, Any]) -> None:
        """Process transaction message"""
        try:
            # Extract transaction data
            transaction_id = message.get('transaction_id')
            account_id = message.get('account_id')
            amount = message.get('amount')
            
            self.logger.debug(f"Processing transaction {transaction_id} for account {account_id}")
            
            # Here you would typically:
            # 1. Validate transaction data
            # 2. Calculate risk score
            # 3. Check for fraud patterns
            # 4. Store in database
            # 5. Generate alerts if needed
            
            # For now, just log the processing
            self.logger.info(f"Processed transaction: {transaction_id}, Amount: {amount}")
            
        except Exception as e:
            self.logger.error(f"Error processing transaction message: {str(e)}")
    
    def _process_account_update_message(self, message: Dict[str, Any]) -> None:
        """Process account update message"""
        try:
            account_id = message.get('account_id')
            update_type = message.get('update_type')
            
            self.logger.debug(f"Processing account update for {account_id}: {update_type}")
            
            # Process account updates
            # This could include risk profile updates, status changes, etc.
            
        except Exception as e:
            self.logger.error(f"Error processing account update message: {str(e)}")
    
    def _process_fraud_alert_message(self, message: Dict[str, Any]) -> None:
        """Process fraud alert message"""
        try:
            alert_id = message.get('alert_id')
            severity = message.get('severity')
            
            self.logger.info(f"Processing fraud alert {alert_id} with severity {severity}")
            
            # Process fraud alerts
            # This could include notifications, case creation, etc.
            
        except Exception as e:
            self.logger.error(f"Error processing fraud alert message: {str(e)}")
    
    def _process_messages(self, message_handler: Callable[[str, Dict[str, Any]], None],
                         thread_name: str) -> None:
        """Process messages in a separate thread"""
        self.logger.info(f"Started processing thread: {thread_name}")
        
        while self.running:
            try:
                # In a real implementation, this would pull from a message queue
                # For now, we'll just sleep to simulate processing
                time.sleep(0.1)
                
            except Exception as e:
                self.logger.error(f"Error in processing thread {thread_name}: {str(e)}")
                time.sleep(1)  # Brief pause before retrying
    
    def stop_consuming(self) -> None:
        """Stop consuming messages"""
        try:
            self.running = False
            
            if self.consumer:
                self.consumer.close()
                self.logger.info("Kafka consumer closed")
            
            # Wait for processing threads to finish
            for thread in self.processing_threads:
                thread.join(timeout=5)
            
            self.logger.info("Stopped Kafka consumer")
            
        except Exception as e:
            self.logger.error(f"Error stopping Kafka consumer: {str(e)}")
    
    def get_consumer_metrics(self) -> Dict[str, Any]:
        """Get consumer performance metrics"""
        try:
            if not self.consumer:
                return {}
            
            metrics = {}
            
            # Get partition assignments
            assignments = self.consumer.assignment()
            metrics['assigned_partitions'] = len(assignments)
            
            # Get consumer group metadata
            metadata = self.consumer.list_consumer_group_offsets()
            metrics['consumer_group_offsets'] = len(metadata) if metadata else 0
            
            # Get topic metadata
            topics = self.consumer.topics()
            metrics['available_topics'] = len(topics)
            
            return metrics
            
        except Exception as e:
            self.logger.error(f"Error getting consumer metrics: {str(e)}")
            return {}

class TransactionStreamProcessor:
    """Specialized processor for transaction streams"""
    
    def __init__(self, cassandra_client, fraud_detector):
        self.cassandra_client = cassandra_client
        self.fraud_detector = fraud_detector
        self.logger = logging.getLogger(__name__)
        
        # Processing statistics
        self.processed_count = 0
        self.fraud_detected_count = 0
        self.start_time = datetime.now()
    
    def process_transaction_stream(self, topic: str, message: Dict[str, Any]) -> None:
        """Process transaction from stream"""
        try:
            # Extract transaction data
            transaction = message
            
            # Run fraud detection
            fraud_result = self.fraud_detector.predict_fraud(transaction)
            
            # Enrich transaction with fraud score
            transaction['risk_score'] = fraud_result.get('risk_score', 0)
            transaction['fraud_probability'] = fraud_result.get('fraud_probability', 0)
            transaction['is_fraud'] = fraud_result.get('is_fraud', False)
            
            # Store transaction
            self.cassandra_client.insert_transaction(transaction)
            
            # Create alert if high risk
            if fraud_result.get('risk_score', 0) > 0.8:
                alert_data = {
                    'account_id': transaction.get('account_id'),
                    'transaction_id': transaction.get('transaction_id'),
                    'alert_type': 'high_risk_transaction',
                    'severity': 'high' if fraud_result.get('risk_score', 0) > 0.9 else 'medium',
                    'risk_score': fraud_result.get('risk_score', 0),
                    'description': f"High risk transaction detected with score {fraud_result.get('risk_score', 0):.3f}"
                }
                
                self.cassandra_client.create_fraud_alert(alert_data)
                self.fraud_detected_count += 1
            
            self.processed_count += 1
            
            if self.processed_count % 1000 == 0:
                self._log_processing_stats()
                
        except Exception as e:
            self.logger.error(f"Error processing transaction stream: {str(e)}")
    
    def _log_processing_stats(self) -> None:
        """Log processing statistics"""
        elapsed_time = (datetime.now() - self.start_time).total_seconds()
        processing_rate = self.processed_count / elapsed_time if elapsed_time > 0 else 0
        fraud_rate = (self.fraud_detected_count / self.processed_count * 100) if self.processed_count > 0 else 0
        
        self.logger.info(
            f"Processing Stats - "
            f"Processed: {self.processed_count}, "
            f"Fraud Detected: {self.fraud_detected_count}, "
            f"Rate: {processing_rate:.2f} tx/sec, "
            f"Fraud Rate: {fraud_rate:.2f}%"
        )