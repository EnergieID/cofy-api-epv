import datetime as dt

import polars as pl
from cofy.api import ValidationFailedError
from cofy.modules.simultaneity import RatioSource
from cofy.modules.timeseries import ISODuration, Timeseries, TimeseriesColumn
from sqlalchemy import func, select

from db.schema import history_table
from db.source import BaseDBSource

# Minimum lookback so a stored point before `start` can be repeated forward when a
# finer resolution than the stored one is requested.
MIN_LOOKBACK = dt.timedelta(days=7)


class SimultaneityDBSource(BaseDBSource, RatioSource):
    """Serves the pre-computed simultaneity fraction from the history table, filtered by itemid.

    The values are computed upstream and stored as a fraction, at whatever period their
    producer chose (weekly in practice). Requests are answered at the requested resolution
    by resampling under the declared `mean` aggregation: at a finer resolution each value
    repeats forward, at a coarser one the values in a bucket average.
    """

    # The stored values are a fraction (0-1), not a percentage.
    unit = None

    def __init__(self, db_url: str, itemid: int):
        super().__init__(db_url)
        self.itemid = itemid

    @property
    def supported_resolutions(self) -> list[str]:
        return []

    @property
    def columns(self) -> list[TimeseriesColumn]:
        return [
            TimeseriesColumn(
                name="value",
                description="The simultaneity fraction.",
                unit=self.unit,
                aggregation=self.aggregation,
            )
        ]

    async def _fetch_timeseries(
        self,
        start: dt.datetime,
        end: dt.datetime,
        resolution: ISODuration,
        **kwargs,
    ) -> Timeseries:
        """Fetch the stored simultaneity data points between start and end, resampled to the requested resolution."""
        if start.tzinfo is None:
            start = start.replace(tzinfo=dt.UTC)
        if end.tzinfo is None:
            end = end.replace(tzinfo=dt.UTC)

        async with self._engine.connect() as connection:
            native = await self._native_resolution(connection)
            lookback = max(MIN_LOOKBACK, native) if native is not None else MIN_LOOKBACK
            statement = (
                select(history_table.c.clock, history_table.c.value)
                .where(history_table.c.itemid == self.itemid)
                .where(history_table.c.clock >= self._to_epoch_seconds(start - lookback))
                .where(history_table.c.clock < self._to_epoch_seconds(end))
                .order_by(history_table.c.clock.asc())
            )
            result = await connection.execute(statement)
            rows = [(int(clock), float(value)) for clock, value in result.all()]

        frame = self._build_frame(rows)
        if native is not None and resolution != native:
            if not isinstance(resolution, dt.timedelta):
                raise ValidationFailedError(f"Resolution {resolution} is not supported for this source.")
            if resolution < native:
                return Timeseries(frame=self._repeat_forward(frame, start, end, resolution))
            frame = self._resample_frame(frame, resolution, native)
            # A coarser bucket starting before `start` can still hold in-range data.
            frame = frame.filter((pl.col("timestamp") + resolution > start) & (pl.col("timestamp") < end))
            return Timeseries(frame=frame)

        # Only return data points within the requested range.
        frame = frame.filter((pl.col("timestamp") >= start) & (pl.col("timestamp") < end))
        return Timeseries(frame=frame)

    @staticmethod
    def _repeat_forward(
        frame: pl.DataFrame, start: dt.datetime, end: dt.datetime, resolution: dt.timedelta
    ) -> pl.DataFrame:
        """A dense grid over [start, end) at `resolution`, each point holding the most recent stored value.

        Under the `mean` aggregation a value holds throughout its interval, so a finer
        resolution repeats it forward. Points before the first stored value stay empty:
        nothing is known before then.
        """
        schema = {"timestamp": pl.Datetime(time_zone="UTC")}
        n_steps = -(-(end - start) // resolution)  # ceil, so a partial last interval is kept
        if n_steps <= 0:
            return pl.DataFrame(schema={**schema, "value": pl.Float64})

        grid = pl.DataFrame(
            {"timestamp": [start + resolution * i for i in range(n_steps)]},
            schema=schema,
        )
        return grid.join_asof(frame.sort("timestamp"), on="timestamp", strategy="backward").drop_nulls()

    async def _native_resolution(self, connection) -> dt.timedelta | None:
        """The typical spacing between the item's stored data points, e.g. 7 days for weekly simultaneity.

        Derived from the median gap between consecutive points so a single request window
        (which may hold one or two points) does not decide the resampling behaviour.
        """
        gap = (history_table.c.clock - func.lag(history_table.c.clock).over(order_by=history_table.c.clock)).label(
            "gap"
        )
        gaps = select(gap).where(history_table.c.itemid == self.itemid).subquery()
        statement = select(func.percentile_cont(0.5).within_group(gaps.c.gap)).where(gaps.c.gap.is_not(None))
        median_gap = (await connection.execute(statement)).scalar()
        return dt.timedelta(seconds=round(float(median_gap))) if median_gap is not None else None
