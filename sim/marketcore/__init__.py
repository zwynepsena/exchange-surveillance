"""
Shared, neutral code used by both the simulator (marketsim) and the detector (surveillance).

It knows only the engine's public interface: the engine-events JSON, the raw Parquet layout and how to rebuild a book
from events. It never imports marketsim or surveillance.
"""
