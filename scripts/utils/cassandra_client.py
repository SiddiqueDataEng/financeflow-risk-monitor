"""
Cassandra Client for Financial Data Storage
Handles high-volume transaction data and risk metrics
"""

import logging
from typing import Dict, List, Any, Optional
from datetime import datetime, timedelta
from cassandra.cluster import Cluster
from cassandra.auth import PlainTextAuthProvider
from cassandra.policies import DCAwareRoundRobinPolicy
import json
import uuid

class CassandraClient:
    """Cassandra client for financial risk monitoring data"""
    
    def __init__(self, hosts: List[str] = ['cassandra'], 
                 keyspace: str = 'financial_risk',
                 username: str = 'cassandra', 
                 password: str = 'cassandra'):
        self.hosts = hosts
        self.keyspace = keyspace
        
        # Setup logging
        logging.basicConfig(level=logging.INFO)
        self.logger = logging.getLogger(__name__)
        
        # Setup authentication
        auth_provider = PlainTextAuthProvider(username=username, password=password)
        
        # Create cluster connection
        self.cluster = Cluster(
            hosts,
            auth_provider=auth_provider,
            load_balancing_policy=DCAwareRoundRobinPolicy()
        )
        
        self.session = None
        self._connect()
        self._create_keyspace_and_tables()
    
    def _connect(self) -> None:
        """Establish connection to Cassandra cluster"""
        try:
            self.session = self.cluster.connect()
            self.logger.info("Connected to Cassandra cluster successfully")
        except Exception as e:
            self.logger.error(f"Error connecting to Cassandra: {str(e)}")
            raise
    
    def _create_keyspace_and_tables(self) -> None:
        """Create keyspace and tables for financial risk data"""
        try:
            # Create keyspace
            self.session.execute(f"""
                CREATE KEYSPACE IF NOT EXISTS {self.keyspace}
                WITH replication = {{
                    'class': 'SimpleStrategy',
                    'replication_factor': 3
                }}
            """)
            
            self.session.set_keyspace(self.keyspace)
            
            # Transactions table (partitioned by date for time-series queries)
            self.session.execute("""
                CREATE TABLE IF NOT EXISTS transactions (
                    partition_date date,
                    transaction_id uuid,
                    timestamp timestamp,
                    account_id text,
                    amount decimal,
                    currency text,
                    transaction_type text,
                    merchant_id text,
                    merchant_category text,
                    location text,
                    channel text,
                    risk_score double,
                    fraud_probability double,
                    is_fraud boolean,
                    created_at timestamp,
                    PRIMARY KEY (partition_date, timestamp, transaction_id)
                ) WITH CLUSTERING ORDER BY (timestamp DESC)
            """)
            
            # Account risk profiles
            self.session.execute("""
                CREATE TABLE IF NOT EXISTS account_risk_profiles (
                    account_id text PRIMARY KEY,
                    risk_level text,
                    risk_score double,
                    fraud_history_count int,
                    last_fraud_date timestamp,
                    account_age_days int,
                    average_transaction_amount decimal,
                    transaction_frequency double,
                    unusual_activity_flags set<text>,
                    last_updated timestamp
                )
            """)
            
            # Real-time risk scores (TTL for recent data)
            self.session.execute("""
                CREATE TABLE IF NOT EXISTS realtime_risk_scores (
                    account_id text,
                    score_timestamp timestamp,
                    risk_score double,
                    risk_factors map<text, double>,
                    alert_level text,
                    PRIMARY KEY (account_id, score_timestamp)
                ) WITH CLUSTERING ORDER BY (score_timestamp DESC)
                AND default_time_to_live = 86400
            """)
            
            # Fraud alerts
            self.session.execute("""
                CREATE TABLE IF NOT EXISTS fraud_alerts (
                    alert_id uuid PRIMARY KEY,
                    account_id text,
                    transaction_id uuid,
                    alert_type text,
                    severity text,
                    risk_score double,
                    alert_timestamp timestamp,
                    description text,
                    status text,
                    investigated_by text,
                    resolution text,
                    resolved_at timestamp
                )
            """)
            
            # Risk model performance metrics
            self.session.execute("""
                CREATE TABLE IF NOT EXISTS model_performance (
                    model_name text,
                    evaluation_date date,
                    metric_name text,
                    metric_value double,
                    PRIMARY KEY (model_name, evaluation_date, metric_name)
                )
            """)
            
            # Merchant risk profiles
            self.session.execute("""
                CREATE TABLE IF NOT EXISTS merchant_risk_profiles (
                    merchant_id text PRIMARY KEY,
                    merchant_name text,
                    category text,
                    risk_level text,
                    fraud_rate double,
                    chargeback_rate double,
                    transaction_volume_30d bigint,
                    average_transaction_amount decimal,
                    high_risk_indicators set<text>,
                    last_updated timestamp
                )
            """)
            
            self.logger.info("Created Cassandra keyspace and tables successfully")
            
        except Exception as e:
            self.logger.error(f"Error creating Cassandra schema: {str(e)}")
            raise
    
    def insert_transaction(self, transaction_data: Dict[str, Any]) -> None:
        """Insert transaction data"""
        try:
            # Prepare transaction data
            transaction_id = uuid.UUID(transaction_data.get('transaction_id', str(uuid.uuid4())))
            timestamp = datetime.fromisoformat(transaction_data['timestamp'].replace('Z', '+00:00'))
            partition_date = timestamp.date()
            
            query = """
                INSERT INTO transactions (
                    partition_date, transaction_id, timestamp, account_id, amount,
                    currency, transaction_type, merchant_id, merchant_category,
                    location, channel, risk_score, fraud_probability, is_fraud, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """
            
            self.session.execute(query, [
                partition_date,
                transaction_id,
                timestamp,
                transaction_data.get('account_id'),
                float(transaction_data.get('amount', 0)),
                transaction_data.get('currency', 'USD'),
                transaction_data.get('transaction_type'),
                transaction_data.get('merchant_id'),
                transaction_data.get('merchant_category'),
                transaction_data.get('location'),
                transaction_data.get('channel'),
                float(transaction_data.get('risk_score', 0)),
                float(transaction_data.get('fraud_probability', 0)),
                transaction_data.get('is_fraud', False),
                datetime.now()
            ])
            
            self.logger.debug(f"Inserted transaction {transaction_id}")
            
        except Exception as e:
            self.logger.error(f"Error inserting transaction: {str(e)}")
            raise
    
    def insert_batch_transactions(self, transactions: List[Dict[str, Any]]) -> None:
        """Insert multiple transactions in batch"""
        try:
            from cassandra.concurrent import execute_concurrent_with_args
            
            query = """
                INSERT INTO transactions (
                    partition_date, transaction_id, timestamp, account_id, amount,
                    currency, transaction_type, merchant_id, merchant_category,
                    location, channel, risk_score, fraud_probability, is_fraud, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """
            
            # Prepare batch data
            batch_data = []
            for transaction in transactions:
                transaction_id = uuid.UUID(transaction.get('transaction_id', str(uuid.uuid4())))
                timestamp = datetime.fromisoformat(transaction['timestamp'].replace('Z', '+00:00'))
                partition_date = timestamp.date()
                
                batch_data.append([
                    partition_date,
                    transaction_id,
                    timestamp,
                    transaction.get('account_id'),
                    float(transaction.get('amount', 0)),
                    transaction.get('currency', 'USD'),
                    transaction.get('transaction_type'),
                    transaction.get('merchant_id'),
                    transaction.get('merchant_category'),
                    transaction.get('location'),
                    transaction.get('channel'),
                    float(transaction.get('risk_score', 0)),
                    float(transaction.get('fraud_probability', 0)),
                    transaction.get('is_fraud', False),
                    datetime.now()
                ])
            
            # Execute batch insert
            execute_concurrent_with_args(self.session, query, batch_data, concurrency=50)
            
            self.logger.info(f"Inserted {len(transactions)} transactions in batch")
            
        except Exception as e:
            self.logger.error(f"Error inserting batch transactions: {str(e)}")
            raise
    
    def update_account_risk_profile(self, account_data: Dict[str, Any]) -> None:
        """Update account risk profile"""
        try:
            query = """
                INSERT INTO account_risk_profiles (
                    account_id, risk_level, risk_score, fraud_history_count,
                    last_fraud_date, account_age_days, average_transaction_amount,
                    transaction_frequency, unusual_activity_flags, last_updated
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """
            
            self.session.execute(query, [
                account_data.get('account_id'),
                account_data.get('risk_level'),
                float(account_data.get('risk_score', 0)),
                int(account_data.get('fraud_history_count', 0)),
                account_data.get('last_fraud_date'),
                int(account_data.get('account_age_days', 0)),
                float(account_data.get('average_transaction_amount', 0)),
                float(account_data.get('transaction_frequency', 0)),
                set(account_data.get('unusual_activity_flags', [])),
                datetime.now()
            ])
            
            self.logger.debug(f"Updated risk profile for account {account_data.get('account_id')}")
            
        except Exception as e:
            self.logger.error(f"Error updating account risk profile: {str(e)}")
            raise
    
    def insert_realtime_risk_score(self, account_id: str, risk_data: Dict[str, Any]) -> None:
        """Insert real-time risk score"""
        try:
            query = """
                INSERT INTO realtime_risk_scores (
                    account_id, score_timestamp, risk_score, risk_factors, alert_level
                ) VALUES (?, ?, ?, ?, ?)
            """
            
            self.session.execute(query, [
                account_id,
                datetime.now(),
                float(risk_data.get('risk_score', 0)),
                risk_data.get('risk_factors', {}),
                risk_data.get('alert_level', 'low')
            ])
            
        except Exception as e:
            self.logger.error(f"Error inserting real-time risk score: {str(e)}")
            raise
    
    def create_fraud_alert(self, alert_data: Dict[str, Any]) -> str:
        """Create fraud alert"""
        try:
            alert_id = uuid.uuid4()
            
            query = """
                INSERT INTO fraud_alerts (
                    alert_id, account_id, transaction_id, alert_type, severity,
                    risk_score, alert_timestamp, description, status
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """
            
            self.session.execute(query, [
                alert_id,
                alert_data.get('account_id'),
                uuid.UUID(alert_data.get('transaction_id')) if alert_data.get('transaction_id') else None,
                alert_data.get('alert_type'),
                alert_data.get('severity'),
                float(alert_data.get('risk_score', 0)),
                datetime.now(),
                alert_data.get('description'),
                'open'
            ])
            
            self.logger.info(f"Created fraud alert {alert_id}")
            return str(alert_id)
            
        except Exception as e:
            self.logger.error(f"Error creating fraud alert: {str(e)}")
            raise
    
    def get_account_transactions(self, account_id: str, days_back: int = 30) -> List[Dict[str, Any]]:
        """Get recent transactions for an account"""
        try:
            start_date = (datetime.now() - timedelta(days=days_back)).date()
            
            query = """
                SELECT * FROM transactions
                WHERE partition_date >= ? AND account_id = ?
                ORDER BY timestamp DESC
                LIMIT 1000
            """
            
            rows = self.session.execute(query, [start_date, account_id])
            
            transactions = []
            for row in rows:
                transactions.append({
                    'transaction_id': str(row.transaction_id),
                    'timestamp': row.timestamp.isoformat(),
                    'account_id': row.account_id,
                    'amount': float(row.amount),
                    'currency': row.currency,
                    'transaction_type': row.transaction_type,
                    'merchant_id': row.merchant_id,
                    'risk_score': row.risk_score,
                    'fraud_probability': row.fraud_probability,
                    'is_fraud': row.is_fraud
                })
            
            return transactions
            
        except Exception as e:
            self.logger.error(f"Error getting account transactions: {str(e)}")
            return []
    
    def get_high_risk_accounts(self, risk_threshold: float = 0.7) -> List[Dict[str, Any]]:
        """Get accounts with high risk scores"""
        try:
            query = """
                SELECT * FROM account_risk_profiles
                WHERE risk_score >= ?
                ALLOW FILTERING
            """
            
            rows = self.session.execute(query, [risk_threshold])
            
            high_risk_accounts = []
            for row in rows:
                high_risk_accounts.append({
                    'account_id': row.account_id,
                    'risk_level': row.risk_level,
                    'risk_score': row.risk_score,
                    'fraud_history_count': row.fraud_history_count,
                    'last_updated': row.last_updated.isoformat() if row.last_updated else None
                })
            
            return high_risk_accounts
            
        except Exception as e:
            self.logger.error(f"Error getting high risk accounts: {str(e)}")
            return []
    
    def get_active_fraud_alerts(self) -> List[Dict[str, Any]]:
        """Get active fraud alerts"""
        try:
            query = """
                SELECT * FROM fraud_alerts
                WHERE status = 'open'
                ALLOW FILTERING
            """
            
            rows = self.session.execute(query)
            
            alerts = []
            for row in rows:
                alerts.append({
                    'alert_id': str(row.alert_id),
                    'account_id': row.account_id,
                    'transaction_id': str(row.transaction_id) if row.transaction_id else None,
                    'alert_type': row.alert_type,
                    'severity': row.severity,
                    'risk_score': row.risk_score,
                    'alert_timestamp': row.alert_timestamp.isoformat(),
                    'description': row.description,
                    'status': row.status
                })
            
            return alerts
            
        except Exception as e:
            self.logger.error(f"Error getting active fraud alerts: {str(e)}")
            return []
    
    def close(self) -> None:
        """Close Cassandra connection"""
        try:
            if self.cluster:
                self.cluster.shutdown()
                self.logger.info("Cassandra connection closed successfully")
        except Exception as e:
            self.logger.error(f"Error closing Cassandra connection: {str(e)}")