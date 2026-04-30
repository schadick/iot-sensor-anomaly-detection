import pytest
import os
import sys
from unittest.mock import MagicMock, patch, PropertyMock

# Add spark directory to sys.path so we can import anomaly_detection
sys.path.append('/opt/bitnami/spark/jobs')
sys.path.append(os.path.join(os.getcwd(), 'spark')) # Fallback for local runs

import anomaly_detection

@pytest.fixture(autouse=True)
def clear_global_state():
    """Clear the global models_state before each test."""
    anomaly_detection.models_state = {}

def test_get_or_create_model_fresh():
    sensor_id = "test-sensor"
    state = anomaly_detection.get_or_create_model(sensor_id)
    
    assert sensor_id in anomaly_detection.models_state
    assert state['total_obs'] == 0
    assert state['tp'] == 0
    assert 'anomaly_model' in state

def test_get_or_create_model_migration():
    # Simulate an old saved state missing new keys
    sensor_id = "old-sensor"
    old_state = {
        'anomaly_model': MagicMock(),
        'drift_detector': MagicMock(),
        'mean': MagicMock(),
        'var': MagicMock(),
        'min': MagicMock(),
        'max': MagicMock()
    }
    
    # Patch os.path.exists and open to simulate loading from disk
    with patch('os.path.exists', return_value=True), \
         patch('builtins.open', patch('unittest.mock.mock_open', MagicMock())), \
         patch('pickle.load', return_value=old_state):
        
        state = anomaly_detection.get_or_create_model(sensor_id)
        
        # Verify migration keys were added
        assert 'tp' in state
        assert state['tp'] == 0
        assert 'total_obs' in state
        assert state['total_obs'] == 0

def test_update_model_state_tp():
    sensor_id = "sensor-1"
    # We need to train the model slightly or mock the anomaly score
    state = anomaly_detection.get_or_create_model(sensor_id)
    
    # Mock the anomaly model to return a high score (anomaly)
    state['anomaly_model'].score_one = MagicMock(return_value=0.99)
    
    # If prediction=True and ground_truth=True -> TP should increment
    new_state, is_anomaly, drift, score = anomaly_detection.update_model_state(sensor_id, 25.0, True)
    
    assert is_anomaly is True
    assert new_state['tp'] == 1
    assert new_state['fp'] == 0

def test_update_model_state_fp():
    sensor_id = "sensor-1"
    state = anomaly_detection.get_or_create_model(sensor_id)
    
    # Mock anomaly
    state['anomaly_model'].score_one = MagicMock(return_value=0.99)
    
    # Prediction=True, Truth=False -> FP
    new_state, is_anomaly, drift, score = anomaly_detection.update_model_state(sensor_id, 25.0, False)
    
    assert is_anomaly is True
    assert new_state['tp'] == 0
    assert new_state['fp'] == 1

def test_update_model_state_drift_reset():
    sensor_id = "sensor-1"
    state = anomaly_detection.get_or_create_model(sensor_id)
    original_model = state['anomaly_model']
    
    # Mock the drift detector's drift_detected property
    with patch('river.drift.ADWIN.drift_detected', new_callable=PropertyMock) as mock_drift:
        mock_drift.return_value = True
        
        new_state, is_anomaly, drift, score = anomaly_detection.update_model_state(sensor_id, 25.0, False)
        
        assert drift is True
        assert new_state['total_drifts'] == 1
        assert new_state['anomaly_model'] is not original_model # Model was reset
