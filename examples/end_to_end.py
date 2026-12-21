"""Runnable end-to-end example: python3 examples/end_to_end.py"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from message_queue import Broker


def main():
    broker = Broker.demo()
    for i in range(5):
        broker.publish_to_exchange("events", "job.created",
                                   {"task": "thumbnail", "id": i},
                                   priority=5 + (i % 3))
    broker.publish("jobs", {"task": "broken"}, priority=9)

    def handle(payload, message):
        if payload.get("task") == "broken":
            raise RuntimeError("simulated handler failure")
        print(f"done: {payload}")

    worker = broker.consumer("jobs", "worker-1", prefetch=10)
    print(worker.process_available(handle))
    # Fast-forward past the retry back-off so the poison message exhausts
    # its attempts and lands in the dead-letter queue.
    import time
    for step in (10, 20):
        print(worker.process_available(handle, at=time.time() + step))
    print("\nDead letters:", broker.dead_letters.summary())
    print("\n" + broker.report())


if __name__ == "__main__":
    main()
