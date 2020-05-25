"""
FinanceFlow Risk Monitor - Fraud Detection DAG
Real-time fraud detection and risk assessment pipeline
"""

import os
import json
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Any

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.models import Variable
from airflow.utils.task_group import TaskGroup
from airflow.providers.postgres.operators.postgres import PostgresOperator

# Import custom modules
import sys
sys.path.append('/opt/airflow/scripts')
from data_collectors.banking_api_collector import BankingAPICollector
from data_collectors.credit_bureau_collector import CreditBureauCollector
from fraud_models.transaction_scorer import TransactionFraudScorer
from fraud_models.behavioral_analyzer import BehavioralAnalyzer
from fraud_models.network_analyzer import NetworkFraudAnalyzer
from utils.cassandra_client import CassandraClient
from utils.elasticsearch_client import ElasticsearchClient
from utils.kafka_producer import KafkaProducer
from utils.vault_client import VaultClient

# Configuration
CASSANDRA_HOSTS = Variable.get("CASSANDRA_HOSTS", default_var="cassandra")
ELASTICSEARCH_HOST = Variable.get("ELASTICSEARCH_HOST", default_var="elasticsearch")
KAFKA_BOOTSTRAP_SERVERS = Variable.get("KAFKA_BOOTSTRAP_SERVERS", default_var="kafka:29092")
VAULT_URL = Variable.get("VAULT_URL", default_var="http://vault:8200")

# DAG Configuration
default_args = {
    'owner': 'risk-management-team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=1),
    'catchup': False,
}

dag = DAG(
    'fraud_detection_pipeline',
    default_args=default_args,
    description='Real-time fraud detection and risk assessment',
    schedule_interval=timedelta(minutes=5),  # Run every 5 minutes
    max_active_runs=1,
    tags=['fraud', 'risk', 'financial', 'real-time'],
)

def collect_transaction_data(**context) -> Dict[str, Any]:
    """Collect recent transaction data from banking APIs"""
    vault_client = VaultClient(VAULT_URL)
    banking_collector = BankingAPICollector(vault_client)
    kafka_producer = KafkaProducer(KAFKA_BOOTSTRAP_SERVERS)
    
    try:
        # Get transactions from last 5 minutes
        end_time = datetime.now()
        start_time = end_time - timedelta(minutes=5)
        
        # Collect from multiple banking channels
        channels = ['online_banking', 'mobile_app', 'atm', 'pos', 'wire_transfer']
        all_transactions = []
        
        for channel in channels:
            try:
                transactions = banking_collector.get_transactions(
                    channel=channel,
                    start_time=start_time,
                    end_time=end_time
                )
                
                for transaction in transactions:
                    transaction['channel'] = channel
                    transaction['collection_time'] = datetime.now().isoformat()
                    all_transactions.append(transaction)
                    
                    # Send to Kafka for real-time processing
                    kafka_producer.send_message('raw-transactions', transaction)
                
                logging.info(f"Collected {len(transactions)} transactions from {channel}")
                
            except Exception as e:
                logging.error(f"Error collecting from {channel}: {str(e)}")
                continue
        
        kafka_producer.close()
        
        transaction_data = {
            'collection_time': datetime.now().isoformat(),
            'total_transactions': len(all_transactions),
            'transactions': all_transactions,
            'channels': channels
        }
        
        logging.info(f"Total transactions collected: {len(all_transactions)}")
        return transaction_data
        
    except Exception as e:
        logging.error(f"Error in transaction collection: {str(e)}")
        raise

def score_transactions_for_fraud(**context) -> Dict[str, Any]:
    """Score transactions for fraud probability"""
    fraud_scorer = TransactionFraudScorer()
    kafka_producer = KafkaProducer(KAFKA_BOOTSTRAP_SERVERS)
    
    # Get transaction data from previous task
    transaction_data = context['ti'].xcom_pull(task_ids='collect_transaction_data')
    
    if not transaction_data or not transaction_data.get('transactions'):
        logging.warning("No transaction data to score")
        return {}
    
    scored_transactions = []
    high_risk_transactions = []
    
    for transaction in transaction_data['transactions']:
        try:
            # Calculate fraud score
            fraud_score = fraud_scorer.calculate_fraud_score(transaction)
            
            # Add risk assessment
            risk_factors = fraud_scorer.identify_risk_factors(transaction)
            
            # Determine risk level
            if fraud_score >= 0.8:
                risk_level = 'HIGH'
                high_risk_transactions.append(transaction)
            elif fraud_score >= 0.6:
                risk_level = 'MEDIUM'
            elif fraud_score >= 0.4:
                risk_level = 'LOW'
            else:
                risk_level = 'MINIMAL'
            
            scored_transaction = {
                **transaction,
                'fraud_score': fraud_score,
                'risk_level': risk_level,
                'risk_factors': risk_factors,
                'scoring_time': datetime.now().isoformat(),
                'model_version': fraud_scorer.get_model_version()
            }
            
            scored_transactions.append(scored_transaction)
            
            # Send scored transaction to Kafka
            kafka_producer.send_message('scored-transactions', scored_transaction)
            
            # Send high-risk transactions to alert queue
            if risk_level == 'HIGH':
                kafka_producer.send_message('fraud-alerts', scored_transaction)
            
        except Exception as e:
            logging.error(f"Error scoring transaction {transaction.get('transaction_id', 'unknown')}: {str(e)}")
            continue
    
    kafka_producer.close()
    
    scoring_results = {
        'total_scored': len(scored_transactions),
        'high_risk_count': len(high_risk_transactions),
        'scoring_time': datetime.now().isoformat(),
        'scored_transactions': scored_transactions,
        'high_risk_transactions': high_risk_transactions
    }
    
    logging.info(f"Scored {len(scored_transactions)} transactions, {len(high_risk_transactions)} high-risk")
    return scoring_results

def analyze_behavioral_patterns(**context) -> Dict[str, Any]:
    """Analyze customer behavioral patterns for anomalies"""
    behavioral_analyzer = BehavioralAnalyzer()
    cassandra_client = CassandraClient(CASSANDRA_HOSTS)
    
    # Get scored transactions
    scoring_results = context['ti'].xcom_pull(task_ids='score_transactions_for_fraud')
    
    if not scoring_results or not scoring_results.get('scored_transactions'):
        logging.warning("No scored transactions for behavioral analysis")
        return {}
    
    behavioral_anomalies = []
    customer_profiles = {}
    
    # Group transactions by customer
    customer_transactions = {}
    for transaction in scoring_results['scored_transactions']:
        customer_id = transaction.get('customer_id')
        if customer_id:
            if customer_id not in customer_transactions:
                customer_transactions[customer_id] = []
            customer_transactions[customer_id].append(transaction)
    
    # Analyze each customer's behavior
    for customer_id, transactions in customer_transactions.items():
        try:
            # Get historical behavior from Cassandra
            historical_behavior = cassandra_client.get_customer_behavior(customer_id, days=30)
            
            # Analyze current vs. historical behavior
            behavioral_analysis = behavioral_analyzer.analyze_customer_behavior(
                customer_id=customer_id,
                current_transactions=transactions,
                historical_behavior=historical_behavior
            )
            
            customer_profiles[customer_id] = behavioral_analysis
            
            # Check for anomalies
            if behavioral_analysis.get('anomaly_score', 0) > 0.7:
                anomaly = {
                    'customer_id': customer_id,
                    'anomaly_score': behavioral_analysis['anomaly_score'],
                    'anomaly_factors': behavioral_analysis.get('anomaly_factors', []),
                    'transaction_count': len(transactions),
                    'detection_time': datetime.now().isoformat()
                }
                behavioral_anomalies.append(anomaly)
                
                logging.warning(f"Behavioral anomaly detected for customer {customer_id}")
            
        except Exception as e:
            logging.error(f"Error analyzing behavior for customer {customer_id}: {str(e)}")
            continue
    
    behavioral_results = {
        'analysis_time': datetime.now().isoformat(),
        'customers_analyzed': len(customer_transactions),
        'anomalies_detected': len(behavioral_anomalies),
        'behavioral_anomalies': behavioral_anomalies,
        'customer_profiles': customer_profiles
    }
    
    logging.info(f"Analyzed {len(customer_transactions)} customers, found {len(behavioral_anomalies)} anomalies")
    return behavioral_results

def detect_network_fraud(**context) -> Dict[str, Any]:
    """Detect fraud patterns using network analysis"""
    network_analyzer = NetworkFraudAnalyzer()
    
    # Get transaction and behavioral data
    scoring_results = context['ti'].xcom_pull(task_ids='score_transactions_for_fraud')
    behavioral_results = context['ti'].xcom_pull(task_ids='analyze_behavioral_patterns')
    
    if not scoring_results or not scoring_results.get('scored_transactions'):
        logging.warning("No transaction data for network analysis")
        return {}
    
    try:
        # Build transaction network
        transaction_network = network_analyzer.build_transaction_network(
            scoring_results['scored_transactions']
        )
        
        # Detect fraud rings
        fraud_rings = network_analyzer.detect_fraud_rings(transaction_network)
        
        # Analyze money laundering patterns
        ml_patterns = network_analyzer.detect_money_laundering_patterns(transaction_network)
        
        # Calculate network risk scores
        network_risks = network_analyzer.calculate_network_risk_scores(transaction_network)
        
        network_analysis = {
            'analysis_time': datetime.now().isoformat(),
            'network_size': len(transaction_network.nodes()),
            'fraud_rings_detected': len(fraud_rings),
            'ml_patterns_detected': len(ml_patterns),
            'high_risk_networks': len([r for r in network_risks if r['risk_score'] > 0.8]),
            'fraud_rings': fraud_rings,
            'ml_patterns': ml_patterns,
            'network_risks': network_risks
        }
        
        logging.info(f"Network analysis: {len(fraud_rings)} fraud rings, {len(ml_patterns)} ML patterns")
        return network_analysis
        
    except Exception as e:
        logging.error(f"Error in network fraud detection: {str(e)}")
        return {}

def generate_fraud_alerts(**context) -> None:
    """Generate and send fraud alerts"""
    elasticsearch_client = ElasticsearchClient(ELASTICSEARCH_HOST)
    kafka_producer = KafkaProducer(KAFKA_BOOTSTRAP_SERVERS)
    
    # Get analysis results
    scoring_results = context['ti'].xcom_pull(task_ids='score_transactions_for_fraud')
    behavioral_results = context['ti'].xcom_pull(task_ids='analyze_behavioral_patterns')
    network_results = context['ti'].xcom_pull(task_ids='detect_network_fraud')
    
    alerts_generated = []
    
    try:
        # Generate transaction-based alerts
        if scoring_results and scoring_results.get('high_risk_transactions'):
            for transaction in scoring_results['high_risk_transactions']:
                alert = {
                    'alert_id': f"TXN_{transaction['transaction_id']}_{int(datetime.now().timestamp())}",
                    'alert_type': 'TRANSACTION_FRAUD',
                    'severity': 'HIGH',
                    'customer_id': transaction.get('customer_id'),
                    'transaction_id': transaction.get('transaction_id'),
                    'fraud_score': transaction.get('fraud_score'),
                    'risk_factors': transaction.get('risk_factors', []),
                    'amount': transaction.get('amount'),
                    'channel': transaction.get('channel'),
                    'created_time': datetime.now().isoformat(),
                    'status': 'OPEN'
                }
                alerts_generated.append(alert)
        
        # Generate behavioral anomaly alerts
        if behavioral_results and behavioral_results.get('behavioral_anomalies'):
            for anomaly in behavioral_results['behavioral_anomalies']:
                alert = {
                    'alert_id': f"BEH_{anomaly['customer_id']}_{int(datetime.now().timestamp())}",
                    'alert_type': 'BEHAVIORAL_ANOMALY',
                    'severity': 'MEDIUM',
                    'customer_id': anomaly['customer_id'],
                    'anomaly_score': anomaly['anomaly_score'],
                    'anomaly_factors': anomaly['anomaly_factors'],
                    'created_time': datetime.now().isoformat(),
                    'status': 'OPEN'
                }
                alerts_generated.append(alert)
        
        # Generate network fraud alerts
        if network_results and network_results.get('fraud_rings'):
            for ring in network_results['fraud_rings']:
                alert = {
                    'alert_id': f"NET_{ring['ring_id']}_{int(datetime.now().timestamp())}",
                    'alert_type': 'FRAUD_RING',
                    'severity': 'CRITICAL',
                    'ring_id': ring['ring_id'],
                    'member_count': ring['member_count'],
                    'total_amount': ring.get('total_amount', 0),
                    'confidence_score': ring.get('confidence_score', 0),
                    'created_time': datetime.now().isoformat(),
                    'status': 'OPEN'
                }
                alerts_generated.append(alert)
        
        # Store alerts in Elasticsearch
        for alert in alerts_generated:
            elasticsearch_client.index_document('fraud-alerts', alert['alert_id'], alert)
            
            # Send to Kafka for real-time processing
            kafka_producer.send_message('fraud-alerts', alert)
        
        kafka_producer.close()
        
        logging.info(f"Generated {len(alerts_generated)} fraud alerts")
        
    except Exception as e:
        logging.error(f"Error generating fraud alerts: {str(e)}")
        raise

def update_risk_models(**context) -> None:
    """Update fraud detection models with latest data"""
    fraud_scorer = TransactionFraudScorer()
    
    try:
        # Get recent fraud cases for model training
        cassandra_client = CassandraClient(CASSANDRA_HOSTS)
        recent_cases = cassandra_client.get_recent_fraud_cases(days=7)
        
        if len(recent_cases) > 100:  # Only retrain if we have enough new data
            # Retrain fraud detection model
            model_performance = fraud_scorer.retrain_model(recent_cases)
            
            logging.info(f"Model retrained with {len(recent_cases)} cases")
            logging.info(f"New model performance: {model_performance}")
            
            # Update model version
            fraud_scorer.update_model_version()
        else:
            logging.info(f"Insufficient data for retraining: {len(recent_cases)} cases")
            
    except Exception as e:
        logging.error(f"Error updating risk models: {str(e)}")
        raise

# Task definitions
with TaskGroup("data_collection", dag=dag) as collection_group:
    
    collect_transactions = PythonOperator(
        task_id='collect_transaction_data',
        python_callable=collect_transaction_data,
        pool='banking_api_pool',
    )

with TaskGroup("fraud_analysis", dag=dag) as analysis_group:
    
    score_transactions = PythonOperator(
        task_id='score_transactions_for_fraud',
        python_callable=score_transactions_for_fraud,
    )
    
    analyze_behavior = PythonOperator(
        task_id='analyze_behavioral_patterns',
        python_callable=analyze_behavioral_patterns,
    )
    
    detect_network = PythonOperator(
        task_id='detect_network_fraud',
        python_callable=detect_network_fraud,
    )
    
    # Dependencies within analysis group
    score_transactions >> [analyze_behavior, detect_network]

generate_alerts = PythonOperator(
    task_id='generate_fraud_alerts',
    python_callable=generate_fraud_alerts,
    dag=dag,
)

update_models = PythonOperator(
    task_id='update_risk_models',
    python_callable=update_risk_models,
    dag=dag,
)

# Submit Spark streaming job for real-time processing
start_streaming = BashOperator(
    task_id='start_fraud_streaming',
    bash_command='''
    spark-submit \
        --class com.financeflow.FraudDetectionStream \
        --master spark://spark-master:7077 \
        --deploy-mode client \
        /opt/airflow/spark/streaming_jobs/fraud_detection_stream.py
    ''',
    dag=dag,
)

# Task dependencies
collection_group >> analysis_group >> generate_alerts >> update_models
collection_group >> start_streaming