"""
Real-time Fraud Detection Model
Advanced ML model for detecting fraudulent transactions
"""

import numpy as np
import pandas as pd
import logging
from typing import Dict, List, Any, Tuple
from datetime import datetime, timedelta
import joblib
import json

from sklearn.ensemble import IsolationForest, RandomForestClassifier
from sklearn.preprocessing import StandardScaler, LabelEncoder
from sklearn.model_selection import train_test_split
from sklearn.metrics import classification_report, confusion_matrix, roc_auc_score
import xgboost as xgb

class FraudDetector:
    """Advanced fraud detection model with multiple algorithms"""
    
    def __init__(self):
        # Setup logging
        logging.basicConfig(level=logging.INFO)
        self.logger = logging.getLogger(__name__)
        
        # Model components
        self.isolation_forest = None
        self.random_forest = None
        self.xgboost_model = None
        self.scaler = StandardScaler()
        self.label_encoders = {}
        
        # Feature engineering parameters
        self.velocity_windows = [1, 5, 15, 60]  # minutes
        self.amount_percentiles = [50, 75, 90, 95, 99]
        
        # Fraud detection thresholds
        self.anomaly_threshold = -0.1
        self.fraud_probability_threshold = 0.7
        self.ensemble_threshold = 0.6
        
        # Model performance tracking
        self.model_metrics = {}
        
    def extract_features(self, transaction: Dict[str, Any], 
                        historical_data: List[Dict[str, Any]] = None) -> Dict[str, float]:
        """Extract comprehensive features for fraud detection"""
        features = {}
        
        # Basic transaction features
        features['amount'] = float(transaction.get('amount', 0))
        features['hour'] = datetime.fromisoformat(transaction['timestamp']).hour
        features['day_of_week'] = datetime.fromisoformat(transaction['timestamp']).weekday()
        features['is_weekend'] = 1 if features['day_of_week'] >= 5 else 0
        
        # Merchant and location features
        features['merchant_category'] = self._encode_categorical(
            transaction.get('merchant_category', 'unknown'), 'merchant_category'
        )
        features['country_code'] = self._encode_categorical(
            transaction.get('country', 'unknown'), 'country'
        )
        features['city_code'] = self._encode_categorical(
            transaction.get('city', 'unknown'), 'city'
        )
        
        # Payment method features
        features['payment_method'] = self._encode_categorical(
            transaction.get('payment_method', 'unknown'), 'payment_method'
        )
        features['card_type'] = self._encode_categorical(
            transaction.get('card_type', 'unknown'), 'card_type'
        )
        
        # Amount-based features
        features['amount_log'] = np.log1p(features['amount'])
        features['amount_rounded'] = 1 if features['amount'] % 1 == 0 else 0
        features['amount_cents'] = int((features['amount'] % 1) * 100)
        
        # Historical features (if available)
        if historical_data:
            hist_features = self._extract_historical_features(
                transaction, historical_data
            )
            features.update(hist_features)
        else:
            # Default values when no historical data
            features.update({
                'velocity_1min': 0, 'velocity_5min': 0, 'velocity_15min': 0, 'velocity_60min': 0,
                'avg_amount_1day': features['amount'], 'avg_amount_7day': features['amount'],
                'merchant_frequency': 1, 'location_frequency': 1,
                'time_since_last_transaction': 0, 'amount_deviation_score': 0
            })
        
        return features
    
    def _encode_categorical(self, value: str, category: str) -> int:
        """Encode categorical variables"""
        if category not in self.label_encoders:
            self.label_encoders[category] = LabelEncoder()
            # Initialize with common values
            common_values = {
                'merchant_category': ['grocery', 'gas', 'restaurant', 'retail', 'online', 'unknown'],
                'country': ['US', 'CA', 'UK', 'DE', 'FR', 'unknown'],
                'city': ['new_york', 'los_angeles', 'chicago', 'houston', 'unknown'],
                'payment_method': ['credit_card', 'debit_card', 'digital_wallet', 'bank_transfer', 'unknown'],
                'card_type': ['visa', 'mastercard', 'amex', 'discover', 'unknown']
            }
            self.label_encoders[category].fit(common_values.get(category, ['unknown']))
        
        try:
            return self.label_encoders[category].transform([value])[0]
        except ValueError:
            # Handle unseen categories
            return self.label_encoders[category].transform(['unknown'])[0]
    
    def _extract_historical_features(self, transaction: Dict[str, Any], 
                                   historical_data: List[Dict[str, Any]]) -> Dict[str, float]:
        """Extract features based on historical transaction data"""
        features = {}
        current_time = datetime.fromisoformat(transaction['timestamp'])
        user_id = transaction.get('user_id')
        
        # Filter historical data for the same user
        user_transactions = [
            t for t in historical_data 
            if t.get('user_id') == user_id and 
            datetime.fromisoformat(t['timestamp']) < current_time
        ]
        
        if not user_transactions:
            return {
                'velocity_1min': 0, 'velocity_5min': 0, 'velocity_15min': 0, 'velocity_60min': 0,
                'avg_amount_1day': transaction['amount'], 'avg_amount_7day': transaction['amount'],
                'merchant_frequency': 1, 'location_frequency': 1,
                'time_since_last_transaction': 0, 'amount_deviation_score': 0
            }
        
        # Velocity features (transaction count in time windows)
        for window in self.velocity_windows:
            window_start = current_time - timedelta(minutes=window)
            window_transactions = [
                t for t in user_transactions
                if datetime.fromisoformat(t['timestamp']) >= window_start
            ]
            features[f'velocity_{window}min'] = len(window_transactions)
        
        # Amount-based features
        amounts_1day = [
            t['amount'] for t in user_transactions
            if datetime.fromisoformat(t['timestamp']) >= current_time - timedelta(days=1)
        ]
        amounts_7day = [
            t['amount'] for t in user_transactions
            if datetime.fromisoformat(t['timestamp']) >= current_time - timedelta(days=7)
        ]
        
        features['avg_amount_1day'] = np.mean(amounts_1day) if amounts_1day else transaction['amount']
        features['avg_amount_7day'] = np.mean(amounts_7day) if amounts_7day else transaction['amount']
        
        # Merchant and location frequency
        merchant = transaction.get('merchant_id')
        location = f"{transaction.get('city', '')}_{transaction.get('country', '')}"
        
        features['merchant_frequency'] = sum(
            1 for t in user_transactions if t.get('merchant_id') == merchant
        )
        features['location_frequency'] = sum(
            1 for t in user_transactions 
            if f"{t.get('city', '')}_{t.get('country', '')}" == location
        )
        
        # Time since last transaction
        if user_transactions:
            last_transaction_time = max(
                datetime.fromisoformat(t['timestamp']) for t in user_transactions
            )
            features['time_since_last_transaction'] = (
                current_time - last_transaction_time
            ).total_seconds() / 3600  # hours
        else:
            features['time_since_last_transaction'] = 0
        
        # Amount deviation score
        if amounts_7day:
            mean_amount = np.mean(amounts_7day)
            std_amount = np.std(amounts_7day)
            if std_amount > 0:
                features['amount_deviation_score'] = abs(
                    (transaction['amount'] - mean_amount) / std_amount
                )
            else:
                features['amount_deviation_score'] = 0
        else:
            features['amount_deviation_score'] = 0
        
        return features
    
    def train_models(self, training_data: List[Dict[str, Any]], 
                    labels: List[int]) -> None:
        """Train fraud detection models"""
        self.logger.info("Starting model training...")
        
        # Extract features for all transactions
        feature_list = []
        for transaction in training_data:
            features = self.extract_features(transaction)
            feature_list.append(features)
        
        # Convert to DataFrame
        df = pd.DataFrame(feature_list)
        
        # Handle missing values
        df = df.fillna(0)
        
        # Scale features
        X_scaled = self.scaler.fit_transform(df)
        y = np.array(labels)
        
        # Split data
        X_train, X_test, y_train, y_test = train_test_split(
            X_scaled, y, test_size=0.2, random_state=42, stratify=y
        )
        
        # Train Isolation Forest (unsupervised anomaly detection)
        self.isolation_forest = IsolationForest(
            contamination=0.1,
            random_state=42,
            n_estimators=100
        )
        self.isolation_forest.fit(X_train)
        
        # Train Random Forest
        self.random_forest = RandomForestClassifier(
            n_estimators=100,
            max_depth=10,
            random_state=42,
            class_weight='balanced'
        )
        self.random_forest.fit(X_train, y_train)
        
        # Train XGBoost
        self.xgboost_model = xgb.XGBClassifier(
            n_estimators=100,
            max_depth=6,
            learning_rate=0.1,
            random_state=42,
            scale_pos_weight=len(y_train[y_train == 0]) / len(y_train[y_train == 1])
        )
        self.xgboost_model.fit(X_train, y_train)
        
        # Evaluate models
        self._evaluate_models(X_test, y_test, df.columns)
        
        self.logger.info("Model training completed successfully")
    
    def _evaluate_models(self, X_test: np.ndarray, y_test: np.ndarray, 
                        feature_names: List[str]) -> None:
        """Evaluate trained models"""
        # Isolation Forest evaluation
        anomaly_scores = self.isolation_forest.decision_function(X_test)
        anomaly_predictions = (anomaly_scores < self.anomaly_threshold).astype(int)
        
        # Random Forest evaluation
        rf_predictions = self.random_forest.predict(X_test)
        rf_probabilities = self.random_forest.predict_proba(X_test)[:, 1]
        
        # XGBoost evaluation
        xgb_predictions = self.xgboost_model.predict(X_test)
        xgb_probabilities = self.xgboost_model.predict_proba(X_test)[:, 1]
        
        # Store metrics
        self.model_metrics = {
            'isolation_forest': {
                'accuracy': np.mean(anomaly_predictions == y_test),
                'precision': self._calculate_precision(anomaly_predictions, y_test),
                'recall': self._calculate_recall(anomaly_predictions, y_test)
            },
            'random_forest': {
                'accuracy': np.mean(rf_predictions == y_test),
                'precision': self._calculate_precision(rf_predictions, y_test),
                'recall': self._calculate_recall(rf_predictions, y_test),
                'auc': roc_auc_score(y_test, rf_probabilities)
            },
            'xgboost': {
                'accuracy': np.mean(xgb_predictions == y_test),
                'precision': self._calculate_precision(xgb_predictions, y_test),
                'recall': self._calculate_recall(xgb_predictions, y_test),
                'auc': roc_auc_score(y_test, xgb_probabilities)
            }
        }
        
        self.logger.info(f"Model evaluation completed: {self.model_metrics}")
    
    def predict_fraud(self, transaction: Dict[str, Any], 
                     historical_data: List[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Predict if a transaction is fraudulent"""
        if not all([self.isolation_forest, self.random_forest, self.xgboost_model]):
            raise ValueError("Models not trained. Call train_models() first.")
        
        # Extract features
        features = self.extract_features(transaction, historical_data)
        feature_df = pd.DataFrame([features])
        feature_df = feature_df.fillna(0)
        
        # Scale features
        X_scaled = self.scaler.transform(feature_df)
        
        # Get predictions from all models
        anomaly_score = self.isolation_forest.decision_function(X_scaled)[0]
        is_anomaly = anomaly_score < self.anomaly_threshold
        
        rf_probability = self.random_forest.predict_proba(X_scaled)[0, 1]
        rf_prediction = rf_probability > self.fraud_probability_threshold
        
        xgb_probability = self.xgboost_model.predict_proba(X_scaled)[0, 1]
        xgb_prediction = xgb_probability > self.fraud_probability_threshold
        
        # Ensemble prediction (weighted average)
        ensemble_score = (
            0.3 * (1 if is_anomaly else 0) +
            0.35 * rf_probability +
            0.35 * xgb_probability
        )
        
        is_fraud = ensemble_score > self.ensemble_threshold
        
        # Risk level classification
        if ensemble_score >= 0.8:
            risk_level = 'high'
        elif ensemble_score >= 0.6:
            risk_level = 'medium'
        elif ensemble_score >= 0.3:
            risk_level = 'low'
        else:
            risk_level = 'very_low'
        
        return {
            'transaction_id': transaction.get('transaction_id'),
            'is_fraud': bool(is_fraud),
            'fraud_probability': float(ensemble_score),
            'risk_level': risk_level,
            'model_scores': {
                'anomaly_score': float(anomaly_score),
                'random_forest_probability': float(rf_probability),
                'xgboost_probability': float(xgb_probability)
            },
            'feature_importance': self._get_feature_importance(features),
            'timestamp': datetime.now().isoformat()
        }
    
    def _get_feature_importance(self, features: Dict[str, float]) -> Dict[str, float]:
        """Get feature importance for the prediction"""
        if not self.random_forest:
            return {}
        
        feature_names = list(features.keys())
        importances = self.random_forest.feature_importances_
        
        return dict(zip(feature_names, importances.tolist()))
    
    def _calculate_precision(self, predictions: np.ndarray, y_true: np.ndarray) -> float:
        """Calculate precision score"""
        tp = np.sum((predictions == 1) & (y_true == 1))
        fp = np.sum((predictions == 1) & (y_true == 0))
        return tp / (tp + fp) if (tp + fp) > 0 else 0.0
    
    def _calculate_recall(self, predictions: np.ndarray, y_true: np.ndarray) -> float:
        """Calculate recall score"""
        tp = np.sum((predictions == 1) & (y_true == 1))
        fn = np.sum((predictions == 0) & (y_true == 1))
        return tp / (tp + fn) if (tp + fn) > 0 else 0.0
    
    def save_models(self, model_path: str) -> None:
        """Save trained models to disk"""
        model_data = {
            'isolation_forest': self.isolation_forest,
            'random_forest': self.random_forest,
            'xgboost_model': self.xgboost_model,
            'scaler': self.scaler,
            'label_encoders': self.label_encoders,
            'model_metrics': self.model_metrics
        }
        
        joblib.dump(model_data, model_path)
        self.logger.info(f"Models saved to {model_path}")
    
    def load_models(self, model_path: str) -> None:
        """Load trained models from disk"""
        model_data = joblib.load(model_path)
        
        self.isolation_forest = model_data['isolation_forest']
        self.random_forest = model_data['random_forest']
        self.xgboost_model = model_data['xgboost_model']
        self.scaler = model_data['scaler']
        self.label_encoders = model_data['label_encoders']
        self.model_metrics = model_data.get('model_metrics', {})
        
        self.logger.info(f"Models loaded from {model_path}")
    
    def update_thresholds(self, new_thresholds: Dict[str, float]) -> None:
        """Update fraud detection thresholds"""
        if 'anomaly_threshold' in new_thresholds:
            self.anomaly_threshold = new_thresholds['anomaly_threshold']
        if 'fraud_probability_threshold' in new_thresholds:
            self.fraud_probability_threshold = new_thresholds['fraud_probability_threshold']
        if 'ensemble_threshold' in new_thresholds:
            self.ensemble_threshold = new_thresholds['ensemble_threshold']
        
        self.logger.info(f"Updated thresholds: {new_thresholds}")
    
    def get_model_performance(self) -> Dict[str, Any]:
        """Get current model performance metrics"""
        return {
            'metrics': self.model_metrics,
            'thresholds': {
                'anomaly_threshold': self.anomaly_threshold,
                'fraud_probability_threshold': self.fraud_probability_threshold,
                'ensemble_threshold': self.ensemble_threshold
            },
            'last_updated': datetime.now().isoformat()
        }