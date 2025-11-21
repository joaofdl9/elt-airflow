"""
Centralized schedule definitions for DAGs.

Available schedules:
1. DAILY: 1 AM on weekdays (Mon-Fri)
2. NRT: Every 5 minutes during business hours (7 AM - 6 PM)
3. INTRADAY: Every 2 hours during business hours
4. MANUAL: On-demand execution

Usage:
    from config.schedules import DAILY, TAGS

    @dag(schedule_interval=DAILY, tags=[TAGS[DAILY]])
    def my_pipeline():
        ...
"""

# Daily schedule - 1 AM on weekdays
DAILY = "0 1 * * 1-5"

# Intraday schedule - Every 2 hours
INTRADAY = "0 */2 * * 1-5"

# Near real-time - Every 5 minutes during business hours
NRT = "*/5 7-18 * * 1-6"

# Every 30 minutes
EVERY_30MIN = "*/30 7-18 * * 1-6"

# Manual execution (None = not scheduled)
MANUAL = None

# Automatic tags based on schedule
TAGS = {
    DAILY: "daily_1am",
    NRT: "nrt_5min",
    INTRADAY: "intraday_2h",
    EVERY_30MIN: "every_30min",
    MANUAL: "manual",
}
