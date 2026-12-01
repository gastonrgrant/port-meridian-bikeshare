"""Online station-drain detector.

For each station the model keeps an exponentially weighted average of
how many trips left in a recent window, using only the period before
that window. The live window is scored against that baseline, and the
baseline moves after the score. A spike is therefore not compared with
itself. The detector is not told when the producer emits a pulse.
"""

from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from uuid import uuid4

WINDOW = timedelta(seconds=15)
WINDOW_SECONDS = int(WINDOW.total_seconds())
HISTORY = timedelta(seconds=120)
ALPHA = 0.08
WARMUP_EVENTS = 8
Z_THRESHOLD = 3.5
MIN_DEPARTURES = 14
DEBOUNCE = timedelta(seconds=60)
PRIOR_MEAN = 3.0
PRIOR_VAR = 2.0


@dataclass
class StationBaseline:
    times: deque = field(default_factory=deque)
    mean: float = PRIOR_MEAN
    var: float = PRIOR_VAR
    n: int = 0
    last_alert_at: datetime | None = None

    def observe(self, when: datetime, station: str, neighborhood: str) -> dict | None:
        self.times.append(when)
        horizon = when - WINDOW - HISTORY
        while self.times and self.times[0] < horizon:
            self.times.popleft()

        recent_start = when - WINDOW
        prior_start = recent_start - HISTORY
        recent = 0
        prior = 0
        oldest_prior = None
        for seen_at in self.times:
            if seen_at > recent_start:
                recent += 1
            elif seen_at > prior_start:
                prior += 1
                if oldest_prior is None or seen_at < oldest_prior:
                    oldest_prior = seen_at
        # Scale by the time we have actually observed, so a short run is
        # not treated as a full two minutes of quiet.
        if oldest_prior is None:
            expected = self.mean
            span = 0.0
        else:
            span = (recent_start - oldest_prior).total_seconds()
            if span < WINDOW.total_seconds():
                expected = self.mean
            else:
                expected = prior * (WINDOW.total_seconds() / span)
        self.n += 1

        sigma = max(self.var, self.mean, 1.0) ** 0.5
        z = (recent - self.mean) / sigma
        cooled = self.last_alert_at is None or when - self.last_alert_at >= DEBOUNCE
        alert = None
        if (
            self.n >= WARMUP_EVENTS
            and recent >= MIN_DEPARTURES
            and recent >= self.mean * 2
            and z >= Z_THRESHOLD
            and cooled
        ):
            self.last_alert_at = when
            alert = {
                "anomaly_id": str(uuid4()),
                "detected_at": when.isoformat(),
                "start_station": station,
                "neighborhood": neighborhood,
                "window_departures": recent,
                "baseline_departures": round(self.mean, 2),
                "z_score": round(z, 2),
                "reason": (
                    f"Departures in the last {WINDOW_SECONDS} seconds are far above "
                    "this station's own running baseline."
                ),
            }

        delta = expected - self.mean
        self.mean += ALPHA * delta
        self.var = max(0.25, (1 - ALPHA) * (self.var + ALPHA * delta * delta))
        return alert
