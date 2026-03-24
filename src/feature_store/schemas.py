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
