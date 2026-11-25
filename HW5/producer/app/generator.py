import logging
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from app.kafka_producer import send

logger = logging.getLogger("generator")

users = {}


def new_user(day):
    user_id = f"user_{len(users) + 1}"
    users[user_id] = day
    return user_id


def make_event(session, event_type, timestamp, progress):
    return {
        **session,
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "timestamp": timestamp,
        "progress_seconds": progress,
    }


def make_session(user_id, start):
    if random.random() < 0.5:
        movie_id = f"movie_{random.randint(1, 5)}"
    else:
        movie_id = f"movie_{random.randint(1, 50)}"
    session = {
        "user_id": user_id,
        "movie_id": movie_id,
        "session_id": str(uuid.uuid4()),
        "device_type": random.choice(["MOBILE", "DESKTOP", "TV", "TABLET"]),
    }
    duration = random.randint(80, 150) * 60
    t = start
    events = []

    if random.random() < 0.3:
        events.append(make_event(session, "SEARCHED", t, None))
        t += timedelta(seconds=30)

    events.append(make_event(session, "VIEW_STARTED", t, 0))
    progress = 0
    while True:
        watched = random.randint(15, 60) * 60
        t += timedelta(seconds=watched)
        progress = min(progress + watched, duration)
        if progress == duration:
            events.append(make_event(session, "VIEW_FINISHED", t, progress))
            if random.random() < 0.4:
                events.append(make_event(session, "LIKED", t + timedelta(seconds=10), None))
            break
        events.append(make_event(session, "VIEW_PAUSED", t, progress))
        if random.random() < 0.15:
            break
        t += timedelta(minutes=random.randint(1, 10))
        events.append(make_event(session, "VIEW_RESUMED", t, progress))
    return events


def generate_history():
    today = datetime.now(timezone.utc).date()
    for days_ago in range(8, 0, -1):
        day = today - timedelta(days=days_ago)
        returning = [u for u, first_day in users.items() if random.random() < 0.5 / (day - first_day).days]
        new = [new_user(day) for _ in range(100)]
        count = 0
        for user_id in returning + new:
            start = datetime(day.year, day.month, day.day, tzinfo=timezone.utc) + timedelta(minutes=random.randint(0, 20 * 60))
            for event in make_session(user_id, start):
                send(event)
                count += 1
        logger.info("history for %s: %s users, %s events", day, len(returning) + len(new), count)


def run(with_history):
    if with_history:
        generate_history()
    while True:
        if users and random.random() < 0.7:
            user_id = random.choice(list(users))
        else:
            user_id = new_user(datetime.now(timezone.utc).date())
        start = datetime.now(timezone.utc) - timedelta(hours=4)
        try:
            for event in make_session(user_id, start):
                send(event)
        except Exception:
            logger.exception("failed to send session")
        time.sleep(2)
