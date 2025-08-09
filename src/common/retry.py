import asyncio
import random
from typing import Callable, Type, Tuple

async def async_retry(
    fn: Callable,
    exceptions: Tuple[Type[BaseException], ...],
    tries: int = 5,
    base_delay: float = 0.5,
    max_delay: float = 8.0,
    jitter: float = 0.2,
    *args, **kwargs
):
    attempt = 0
    while True:
        try:
            return await fn(*args, **kwargs)
        except exceptions as e:
            attempt += 1
            if attempt >= tries:
                raise
            delay = min(max_delay, base_delay * (2 ** (attempt - 1)))
            delay = delay * (1.0 + random.uniform(-jitter, jitter))
            await asyncio.sleep(delay)
