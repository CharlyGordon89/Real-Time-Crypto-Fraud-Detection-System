import logging
import json
import sys
import uuid
from datetime import datetime

class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        log_record = {
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "level": record.levelname,
            "service": getattr(record, "service", "unknown"),
            "trace_id": getattr(record, "trace_id", None),
            "message": record.getMessage(),
        }
        extra_data = getattr(record, "extra_data", None)
        if extra_data:
            log_record["extra"] = extra_data
        return json.dumps(log_record, ensure_ascii=False)

class ServiceFilter(logging.Filter):
    """Guarantee `service`, `trace_id`, and `extra_data` exist on every record."""
    def __init__(self, service_name: str):
        super().__init__()
        self.service_name = service_name

    def filter(self, record: logging.LogRecord) -> bool:
        if not hasattr(record, "service") or record.service in (None, "unknown"):
            record.service = self.service_name
        if not hasattr(record, "trace_id"):
            record.trace_id = None
        if not hasattr(record, "extra_data"):
            record.extra_data = None
        return True

def get_logger(service_name: str) -> logging.Logger:
    logger = logging.getLogger(service_name)
    logger.setLevel(logging.INFO)
    logger.propagate = False

    # avoid duplicate handlers on reloads
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonFormatter())
        logger.addHandler(handler)

    # ensure the service field is present on every record
    # (works even when other modules use this logger)
    has_filter = any(isinstance(f, ServiceFilter) for f in logger.filters)
    if not has_filter:
        logger.addFilter(ServiceFilter(service_name))

    return logger

def new_trace_id() -> str:
    return str(uuid.uuid4())

