
import datetime
import functools
import statistics


def audit_logger(func):
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        print(f"[AUDIT] Running {func.__name__} at {datetime.datetime.now()}")
        return func(*args, **kwargs)
    return wrapper


class EnergySensor:
    def __init__(self, block_name, threshold_kwh):
        self.block_name = block_name
        self.threshold_kwh = threshold_kwh
        self.all_readings = []

    def ingest_data(self, raw_data):
        """Add valid (hour, kWh) readings, skipping invalid entries and glitches."""
        for entry in raw_data:
            try:
                hour, kwh = entry
            except (TypeError, ValueError):
                continue

            if not isinstance(hour, int) or not (0 <= hour <= 23):
                continue
            if not isinstance(kwh, (int, float)) or isinstance(kwh, bool) or kwh < 0:
                continue

            self.all_readings.append((hour, kwh))


def spike_stream(readings, threshold):
    """Yield (hour, kWh) readings whose consumption strictly exceeds threshold."""
    for hour, kwh in readings:
        if kwh > threshold:
            yield hour, kwh


class CampusAuditReport(EnergySensor):
    def __init__(self, block_name, threshold_kwh, tariff_rate=8.5):
        super().__init__(block_name, threshold_kwh)
        self.tariff_rate = tariff_rate

    @audit_logger
    def generate_summary(self):
        """Return consumption, cost, spike, and average metrics for this block."""
        readings = self.all_readings
        total_kwh = sum(kwh for _, kwh in readings)

        spike_count = 0
        peak_kwh = None
        for _, kwh in spike_stream(readings, self.threshold_kwh):
            spike_count += 1
            if peak_kwh is None or kwh > peak_kwh:
                peak_kwh = kwh

        mean_hourly_consumption = (
            statistics.mean(kwh for _, kwh in readings) if readings else None
        )

        return {
            "block_name": self.block_name,
            "total_kwh": total_kwh,
            "total_cost": total_kwh * self.tariff_rate,
            "spike_count": spike_count,
            "peak_kwh": peak_kwh,
            "mean_hourly_consumption": mean_hourly_consumption,
        }


# --- TEST HARNESS ---
if __name__ == "__main__":
    cs_block = CampusAuditReport(
        "Computer Science Block", threshold_kwh=50.0, tariff_rate=9.0
    )
    admin_block = CampusAuditReport("Admin Block", threshold_kwh=30.0)

    cs_data = [
        (0, 42.5), (1, -15.0), (2, 55.0),
        (25, 60.0), (3, 50.0), (4, 72.0),
    ]
    admin_data = [(0, 20.0), (1, 35.0)]

    cs_block.ingest_data(cs_data)
    admin_block.ingest_data(admin_data)

    assert len(cs_block.all_readings) == 4
    assert len(admin_block.all_readings) == 2

    stream = spike_stream(cs_block.all_readings, cs_block.threshold_kwh)
    assert hasattr(stream, "__next__")
    assert list(stream) == [(2, 55.0), (4, 72.0)]

    assert cs_block.generate_summary.__name__ == "generate_summary"
    report = cs_block.generate_summary()
    assert isinstance(report, dict) and report["total_kwh"] == 219.5
    print("All assertions passed! Report:", report)
