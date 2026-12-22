import logging
from logging.handlers import RotatingFileHandler
from datetime import datetime, timedelta

def setup_logger():
    logger = logging.getLogger("pipeline_logger")
    logger.setLevel(logging.DEBUG)

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(message)s"
    )

    # File handler (rotates at 5 MB)
    file_handler = RotatingFileHandler(
    f"logs/log_{datetime.now().strftime('%Y-%m-%d')}.txt",
    maxBytes=5*1024*1024,
    backupCount=15
)
    file_handler.setFormatter(formatter)

    # Console handler
    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(console_handler)

    return logger

#setup_logger().info("Logger initialized")