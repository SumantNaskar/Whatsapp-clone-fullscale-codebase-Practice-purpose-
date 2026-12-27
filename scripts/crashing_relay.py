"""The outbox relay, rigged to die at one exact point. Used by scripts/crash_test.py.

os._exit ends the process at once: no exception, no cleanup, no rollback. That is what a power cut
or an out-of-memory kill looks like to the rest of the system.
"""
import os
import sys
from app import outbox

EXIT_CODE = 42

def die(*args, **kwargs):
    print("Relay crashed: "+sys.argv[1], flush=True)
    os._exit(EXIT_CODE)

def rig(point:str):
    if point == "before Cassandra":
        outbox.insert_message = die
    elif point == "between Cassandra and Kafka":
        outbox.publish_messages = die
    elif point == "after Kafka, before the commit":
        real = outbox.publish_messages
        outbox.publish_messages = lambda events: die() if real(events) else set()
    else:
        raise SystemExit("Unknown crash point: "+point)

if __name__ == "__main__":
    rig(sys.argv[1])
    outbox.run()
