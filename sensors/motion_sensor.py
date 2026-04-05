"""
motion_sensor.py
----------------
Simulates a PIR motion sensor (binary: 0 = no motion, 1 = motion detected).
Uses a Markov chain to model realistic activity patterns.
"""

import random
from sensors.base_sensor import BaseSensor


class MotionSensor(BaseSensor):
    """
    Virtual PIR motion sensor.

    Implements a simple 2-state Markov chain:
      - Idle state:  low probability of detecting motion (5%)
      - Active state: high probability of continued motion (70%)
    """

    def __init__(self, config: dict, fog_url: str):
        super().__init__("motion", config, fog_url)
        self._state = 0   # 0 = idle, 1 = motion

    def read(self) -> float:
        """
        Transition between motion / no-motion using Markov probabilities.
        Returns 1.0 (motion) or 0.0 (no motion).
        """
        if self._state == 0:
            # Low probability of motion starting
            self._state = 1 if random.random() < 0.05 else 0
        else:
            # High probability of continuing if already moving
            self._state = 1 if random.random() < 0.70 else 0

        return float(self._state)
