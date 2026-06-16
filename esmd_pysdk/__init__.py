from importlib.metadata import PackageNotFoundError, version

from .claim import Claim, new_claim, new_opinion
from .config import Config, Endpoint, new_config
from .constants import DelayMode, ScheduleMode
from .errors import (
    Error,
    ErrHashSlotIsFull,
    ErrInvalidTopicName,
    ErrMessageTooLarge,
    ErrNoDataFound,
    ErrSessionClosed,
    ErrUnAckSizeExceeded,
)
from .message import ConsumerMessage, Messages, ProducerMessage, new_producer_message
from .driver import new_async_producer, new_consumer, new_producer

try:
    __version__ = version("esmd-pysdk")
except PackageNotFoundError:
    # Fallback for source checkout before package installation.
    __version__ = "0.1.0"


def get_version() -> str:
    return __version__


__all__ = [
    "__version__",
    "get_version",
    "Claim",
    "new_claim",
    "new_opinion",
    "Config",
    "Endpoint",
    "new_config",
    "DelayMode",
    "ScheduleMode",
    "Error",
    "ErrHashSlotIsFull",
    "ErrInvalidTopicName",
    "ErrMessageTooLarge",
    "ErrNoDataFound",
    "ErrSessionClosed",
    "ErrUnAckSizeExceeded",
    "ConsumerMessage",
    "Messages",
    "ProducerMessage",
    "new_producer_message",
    "new_producer",
    "new_async_producer",
    "new_consumer",
]
