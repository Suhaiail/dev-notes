import time

def retry(fn, retries=3, delay=1.0):
    for attempt in range(retries):
        try:
            return fn()
        except Exception:
            if attempt == retries - 1:
                raise
            time.sleep(delay * (2 ** attempt))
