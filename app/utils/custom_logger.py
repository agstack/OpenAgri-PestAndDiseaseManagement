"""Sets the log level from the LOGGING setting."""

import logging

from core import settings

# Set to level specified in .env
logging.basicConfig(level=settings.LOGGING)

def get_logger(api_path_name: str):
    """The logger of a module; None when LOGGING is empty."""
    if settings.LOGGING:
        return logging.getLogger(api_path_name)

    return None
