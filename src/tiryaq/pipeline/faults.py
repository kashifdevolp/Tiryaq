"""Fault injection for tests and drills."""
import os


def crashpoint(name):
    """TIRYAQ_CRASH_AT=<name> kills the process as abruptly as kill -9."""
    if os.environ.get("TIRYAQ_CRASH_AT") == name:
        os._exit(137)
