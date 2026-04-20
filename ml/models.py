from river import anomaly
from river import drift
import numpy as np

class AnomalyDetector:
    """
    Wrapper for River-based online anomaly detection.
    Uses HalfSpaceTrees for anomaly scoring and ADWIN for drift detection.
    """
    def __init__(self, window_size=100):
        self.model = anomaly.HalfSpaceTrees(
            n_trees=10,
            height=8,
            window_size=window_size,
            seed=42
        )
        self.drift_detector = drift.ADWIN()
        self.is_drift_detected = False

    def update(self, x: dict):
        """
        Update model with a new sample and return anomaly score.
        x: dict of features (e.g., {'value': 23.5})
        """
        # 1. Get anomaly score (0 to 1, higher is more anomalous)
        score = self.model.score_one(x)
        
        # 2. Update model
        self.model.learn_one(x)
        
        # 3. Update drift detector with the value
        val = list(x.values())[0]
        self.drift_detector.update(val)
        
        if self.drift_detector.drift_detected:
            self.is_drift_detected = True
        else:
            self.is_drift_detected = False
            
        return score

# Usage Example:
# detector = AnomalyDetector()
# score = detector.update({'value': 25.4})
