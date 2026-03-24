"""Feature store schemas — output feature definitions."""

from dataclasses import dataclass
from datetime import datetime

from src.core.schemas import SparkSchema


@dataclass
class UserFeatures(SparkSchema):
    """Aggregated transaction features per user.

    Computed by the feature streaming job from raw transaction events.
    Used as input to fraud detection models and risk scoring.
    """

    user_id: str
    tx_count_1h: int
    tx_amount_sum_1h: float
    tx_amount_avg_24h: float
    unique_merchants_24h: int
    max_amount_24h: float
    computed_at: datetime


@dataclass
class VelocityFeatures(SparkSchema):
    """Transaction velocity features per user.

    Captures rate-of-change patterns in user behavior — time gaps
    between transactions, amount deltas, frequency acceleration,
    and email frequency across multiple lookback windows.
    Used for fraud detection and risk scoring alongside UserFeatures.
    """

    user_id: str
    avg_time_between_tx: float
    min_time_between_tx: float
    amount_delta: float
    avg_amount_delta: float
    tx_frequency_acceleration: float
    email_tx_count_1d: int
    email_tx_count_2d: int
    email_tx_count_3d: int
    email_tx_count_5d: int
    email_tx_count_7d: int
    computed_at: datetime
