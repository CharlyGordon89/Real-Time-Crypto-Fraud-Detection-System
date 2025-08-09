import asyncio
import signal

def install_shutdown_handler(loop: asyncio.AbstractEventLoop, cancel_task: asyncio.Task):
    stop = asyncio.Event()

    def _sig(*_):
        stop.set()
        cancel_task.cancel()  # cancel main task to break await loops

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _sig)
        except NotImplementedError:
            # Windows / some environments
            pass
    return stop
  