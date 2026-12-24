"""cdcmerge: apply out-of-order, duplicated change events into a table, idempotently."""

from .events import ChangeEvent
from .pipeline import CdcPipeline, MergeStats, SimulatedCrash
from .store import connect, current_rows

__all__ = ["CdcPipeline", "ChangeEvent", "MergeStats", "SimulatedCrash", "connect", "current_rows"]
__version__ = "0.1.0"
