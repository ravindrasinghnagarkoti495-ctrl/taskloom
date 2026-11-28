"""Example tasks. Start a worker with:

taskloom worker examples.tasks:app -q critical,default,emails -c 8
"""

import random
import time

from taskloom import Taskloom

app = Taskloom()  # reads TASKLOOM_REDIS_URL, defaults to redis://localhost:6379/0


@app.task
def add(x, y):
    return x + y


@app.task(queue="critical")
def charge_payment(order_id, amount):
    time.sleep(0.1)
    return {"order_id": order_id, "amount": amount, "status": "captured"}


@app.task(queue="emails", max_retries=5, retry_backoff=2, retry_for=(ConnectionError,))
def send_welcome_email(user_id):
    # Fails about a third of the time to show retries with backoff.
    if random.random() < 0.3:
        raise ConnectionError("SMTP server timed out")
    time.sleep(0.2)
    return {"user_id": user_id, "sent": True}


@app.task(max_retries=2, retry_backoff=1)
def flaky_report():
    raise RuntimeError("report service is down")
