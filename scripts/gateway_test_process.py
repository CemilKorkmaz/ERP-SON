"""Disposable integration tests only. Windows terminate() would bypass all drain logic."""
import os
import signal
import subprocess
import sys
from pathlib import Path


class _WindowsGateway(subprocess.Popen):
    def terminate(self):
        if self.poll() is None and not self.stdin.closed:
            self.stdin.write(b"stop\n")
            self.stdin.close()

    def send_signal(self, sig):
        if sig == signal.SIGTERM:
            return self.terminate()
        return super().send_signal(sig)

    def kill(self):
        # The Windows virtualenv launcher can have a separate Python child.
        if self.poll() is None:
            import psutil
            try:
                for child in psutil.Process(self.pid).children():
                    if child.name().lower() == "python.exe":
                        child.kill()
                        child.wait(timeout=10)
            except psutil.NoSuchProcess:
                pass
            super().terminate()


def launch_gateway(args, **kwargs):
    if os.name != "nt":
        return subprocess.Popen(args, **kwargs)
    kwargs["env"] = dict(kwargs["env"], SystemRoot=os.environ["SystemRoot"])
    kwargs["stdin"] = subprocess.PIPE
    return _WindowsGateway([args[0], str(Path(__file__).resolve()), *args[1:]], **kwargs)


if __name__ == "__main__":
    import runpy
    import threading
    import time

    def watch():
        if sys.stdin.buffer.readline() == b"stop\n":
            while not callable(signal.getsignal(signal.SIGTERM)):
                time.sleep(.02)
            signal.raise_signal(signal.SIGTERM)

    threading.Thread(target=watch, daemon=True).start()
    sys.argv = sys.argv[1:]
    runpy.run_path(sys.argv[0], run_name="__main__")
