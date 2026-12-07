import os
import sys
import queue
import logging
from datetime import datetime
from pathlib import Path

from loguru import logger
from dotenv import load_dotenv

# 1. Global log queue for Web UI - Defined here to be the source of truth
log_queue = queue.Queue()

# Ensure logs directory exists
LOG_DIR = "logs"
Path(LOG_DIR).mkdir(parents=True, exist_ok=True)
STARTUP_TIMESTAMP = datetime.now().strftime("%Y-%m-%d_%H-%M-%S_%f")


def startup_log_path(name: str) -> Path:
    return Path(LOG_DIR) / f"{name}.{STARTUP_TIMESTAMP}.log"


def remove_old_startup_logs(name: str, backup_count: int) -> None:
    old_logs = sorted(
        Path(LOG_DIR).glob(f"{name}.*.log"),
        key=lambda path: path.stat().st_mtime,
        reverse=True,
    )
    previous_logs_to_keep = max(backup_count - 1, 0)
    for path in old_logs[previous_logs_to_keep:]:
        path.unlink(missing_ok=True)

class InterceptHandler(logging.Handler):
    """
    Default handler from loguru docs for intercepting standard logging messages.
    """
    def emit(self, record):
        # Get corresponding Loguru level if it exists
        try:
            level = logger.level(record.levelname).name
        except ValueError:
            level = record.levelno

        # Find caller from where originated the logged message
        frame, depth = logging.currentframe(), 2
        while frame.f_code.co_filename == logging.__file__:
            frame = frame.f_back
            depth += 1

        logger.opt(depth=depth, exception=record.exc_info).bind(name=record.name).log(level, record.getMessage())

def web_sink(message):
    """Sink to push logs to the global queue."""
    # message is a 'loguru.Message' which has a string representation
    # and has already been formatted by the sink's format string.
    log_queue.put(str(message).strip())

def setup_logger(name: str = "trading_engine"):
    load_dotenv()

    # Get config from .env
    log_level = os.getenv("LOG_LEVEL", "INFO").upper()
    backup_count = int(os.getenv("LOG_BACKUP_COUNT", "30"))

    # Initialize global loguru configuration once
    if not hasattr(setup_logger, "_initialized"):
        logger.remove()
        
        # 1. Console Handler (Global for all loggers)
        # We use extra[name] which is provided by logger.bind(name=...)
        logger.add(
            sys.stdout,
            format="<green>{time:YYYY-MM-DD HH:mm:ss}</green> | <cyan>{extra[name]:<15}</cyan> | <level>{level: <8}</level> | <level>{message}</level>",
            level=log_level,
            enqueue=True
        )

        # 2. Web Sink (Global for all loggers)
        logger.add(
            web_sink,
            format="{time:YYYY-MM-DD HH:mm:ss} - {extra[name]} - {level} - {message}",
            level=log_level,
            enqueue=True
        )
        
        # 3. Intercept standard logging (e.g. from FastAPI, uvicorn)
        logging.basicConfig(handlers=[InterceptHandler()], level=0, force=True)
        
        setup_logger._initialized = True
        setup_logger._names = set()

    # 4. File Handler for this specific 'name'
    if name not in setup_logger._names:
        # TODO: do it in future
        # remove_old_startup_logs(name, backup_count)
        logger.add(
            startup_log_path(name),
            format="{time:YYYY-MM-DD HH:mm:ss} - {extra[name]} - [{file}:{line}] - {level} - {message}",
            level=log_level,
            filter=lambda record: record["extra"].get("name") == name,
            enqueue=True,
            encoding="utf-8"
        )
        setup_logger._names.add(name)

    return logger.bind(name=name)

# Global default logger
ENGINE_LOGGER = setup_logger()
