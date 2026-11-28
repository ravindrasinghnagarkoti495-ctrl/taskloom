"""Send a few tasks and wait for their results. Run a worker first, then:

python -m examples.producer
"""

from examples.tasks import add, charge_payment, flaky_report, send_welcome_email
from taskloom import TaskFailed

jobs = {
    "add(2, 3)": add.delay(2, 3),
    "charge_payment": charge_payment.delay("ORD-1001", 499),
    "send_welcome_email": send_welcome_email.delay(42),
    "add in 3s": add.apply_async((10, 20), countdown=3),
}
broken = flaky_report.delay()

for label, result in jobs.items():
    print(f"{label:<20} -> {result.get(timeout=60)}")

try:
    broken.get(timeout=30)
except TaskFailed as exc:
    print(f"{'flaky_report':<20} -> dead-lettered: {exc.error}")
