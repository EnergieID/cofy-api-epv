import datetime as dt

import polars as pl
from cofy.modules.timeseries import ISODuration
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

TIMESERIES_FRAME_SCHEMA = {
    "timestamp": pl.Datetime(time_zone="UTC"),
    "value": pl.Float64,
}


class BaseDBSource:
    def __init__(self, db_url: str, **kwargs):
        super().__init__(**kwargs)
        self._engine: AsyncEngine = create_async_engine(db_url)

    @staticmethod
    def _to_epoch_seconds(value: dt.datetime) -> int:
        if value.tzinfo is None:
            value = value.replace(tzinfo=dt.UTC)
        return int(value.astimezone(dt.UTC).timestamp())

    @property
    def supported_resolutions(self) -> list:
        return ["PT1M", "PT5M", "PT15M", "PT30M", "PT1H", "PT6H", "P1D"]

    @staticmethod
    def _build_frame(rows: list[tuple[int, float]]) -> pl.DataFrame:
        if not rows:
            return pl.DataFrame(schema=TIMESERIES_FRAME_SCHEMA)

        timestamps = [dt.datetime.fromtimestamp(clock, tz=dt.UTC) for clock, _ in rows]
        values = [float(value) for _, value in rows]
        return pl.DataFrame(
            {
                "timestamp": timestamps,
                "value": values,
            },
            schema=TIMESERIES_FRAME_SCHEMA,
        )

    @staticmethod
    def _resample_frame(frame: pl.DataFrame, resolution: ISODuration, native: dt.timedelta) -> pl.DataFrame:
        """Resample a frame from its native resolution to the requested one.

        Under the `mean` aggregation a value holds throughout its interval, so a finer
        resolution repeats it forward; a coarser one averages the values in each bucket.
        """
        if frame.is_empty() or resolution == native:
            return frame
        if not isinstance(resolution, dt.timedelta):
            raise ValueError(f"Resolution {resolution} is not supported.")

        if resolution < native:
            return frame.upsample("timestamp", every=resolution).fill_null(strategy="forward")
        return frame.group_by_dynamic("timestamp", every=resolution).agg(pl.col("value").mean())
