"""Start the parent watchdog before importing the inference stack."""
import os
import runpy
import sys
import threading
import time


def watch(parent: int) -> None:
    while os.getppid() == parent:
        time.sleep(.1)
    # No Python shutdown hooks or waiting on a blocked network thread.
    os._exit(70)


if __name__ == "__main__":
    pid = int(sys.argv[1])
    if pid != os.getppid():
        sys.exit(70)
    threading.Thread(target=watch, args=(pid,), daemon=True).start()
    runpy.run_module("lagscope.engine", run_name="__main__")
