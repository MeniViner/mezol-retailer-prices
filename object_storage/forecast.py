"""Thirty-day R2 Standard cost scenarios using explicit workload assumptions."""

from .releases import MAX_STATE, OBJECT_OVERHEAD


def ceil_div(value, unit):
    return (value + unit - 1) // unit


def forecast(payload_bytes, objects, retained, change_percent, runs_per_day, daily_users,
             cold_reads, miss_percent):
    if min(payload_bytes, objects, retained) < 1 or min(runs_per_day, daily_users, cold_reads) < 0:
        raise ValueError("Payload, object count and retained releases must be positive")
    if not 0 <= change_percent <= 100 or not 0 <= miss_percent <= 100:
        raise ValueError("Percentages must be in [0, 100]")

    # Payload includes the release manifest; changed blobs round up independently.
    changed_blobs = ceil_div((objects - 1) * change_percent, 100)
    stored_objects = objects + (retained - 1) * (changed_blobs + 1) + 1
    # Keep manifest growth outside the payload change ratio since its hash almost always changes.
    retained_bytes = (retained - 1) * (ceil_div(payload_bytes * change_percent, 100) + 256 * objects)
    peak = payload_bytes + retained_bytes + stored_objects * OBJECT_OVERHEAD + MAX_STATE

    runs = 30 * runs_per_day
    writes = objects + 2 + ceil_div(objects + 1, 1000)
    writes += max(0, runs - 1) * (changed_blobs + 3 + ceil_div(stored_objects, 1000))
    if not runs:
        writes = 0
    # Read-back includes old and new payloads, both release manifests and the root.
    operational_reads = runs * (2 * objects + 1)
    logical_reads = 30 * daily_users * cold_reads
    origin_reads = ceil_div(logical_reads * miss_percent, 100)
    class_b = operational_reads + origin_reads

    storage_units = max(0, ceil_div(peak, 1_000_000_000) - 10)
    a_units = max(0, ceil_div(writes, 1_000_000) - 1)
    b_units = max(0, ceil_div(class_b, 1_000_000) - 10)
    cost_mills = storage_units * 15 + a_units * 4500 + b_units * 360
    return {
        "assumption_days": 30, "storage_peak_bytes": peak, "class_a": writes,
        "class_b": class_b, "operational_class_b": operational_reads,
        "user_logical_reads": logical_reads, "user_origin_class_b": origin_reads,
        "standard_r2_only_usd": f"{cost_mills // 1000}.{cost_mills % 1000:03d}",
    }
