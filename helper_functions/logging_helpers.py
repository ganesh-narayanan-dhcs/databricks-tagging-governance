"""Helpers for creating consistently configured Python loggers."""

import logging
import sys
from datetime import datetime, timezone
from functools import wraps

def get_logger(name: str, level: int = logging.INFO) -> logging.Logger:
    """Return a logger with a console handler configured once."""
    # Find the named logger and set the level of messages it will show.
    logger = logging.getLogger(name)
    logger.setLevel(level)

    # Add one console output setup so messages are not printed repeatedly.
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
        logger.addHandler(handler)
    else:
        # Keep notebook messages in the current cell's output stream.
        for handler in logger.handlers:
            if type(handler) is logging.StreamHandler:
                handler.setStream(sys.stdout)

    # Keep these messages from being sent to another logger as well.
    logger.propagate = False
    return logger

# Wrapper to log start time, end time, and errors for a function/step.
def log_step_times(step_name: str):
    """Print UTC start, completion, or error messages around a function call."""
    # Decorator function that will wrap other functions.
    def decorator(func):
        # Use @wraps to preserve the original function's metadata.
        @wraps(func)
        # Define the wrapper function that replaces the original when called.
        def wrapper(*args, **kwargs):
            print(f"------------------------\n[{datetime.now(timezone.utc).isoformat()}] START {step_name}")
            try:
                # Execute the original function and capture its result.
                result = func(*args, **kwargs)
                print(f"[{datetime.now(timezone.utc).isoformat()}] END   {step_name}\n------------------------")
                # Return the result from the original function.
                return result
            except Exception as exc:
                print(f"[{datetime.now(timezone.utc).isoformat()}] ERROR {step_name}: {exc}")
                # Re-raise the exception so the calling code knows something failed.
                raise
        # Return the wrapper function to replace the original.
        return wrapper
    # Return the decorator so it can be used with the @ symbol.
    return decorator