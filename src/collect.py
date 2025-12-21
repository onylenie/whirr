from typing import Tuple
from dataclasses import dataclass


@dataclass(frozen=True)
class InferenceResult:
    """Результат инференса для одного канала.

    Attributes:
        channel_id: ID канала (0-7)
        timestamp: Временная метка аудиофрагмента
        category_pred: Tuple[category_id, confidence]
        target_pred: Tuple[target_id, confidence]
    """
    channel_id: int
    timestamp: float
    category_pred: Tuple[int, float]
    target_pred: Tuple[int, float]