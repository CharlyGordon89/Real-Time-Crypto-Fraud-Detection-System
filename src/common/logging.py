import logging
import json
import sys
import uuid
from datetime import datetime

class JsonFormatter(logging.Formatter):
    def format(self, record):
        log_record = {
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "level": record.levelname,
            "service": getattr(record, "service", "unknown"),
            "trace_id": getattr(record, "trace_id", None),
            "message": record.getMessage(),
        }
        if hasattr(record, "extra_data") and record.extra_data:
            log_record["extra"] = record.extra_data
        return json.dumps(log_record)

def get_logger(service_name: str):
    handler = logging.StreamHandler(sys.stdout)
    formatter = JsonFormatter()
    handler.setFormatter(formatter)

    logger = logging.getLogger(service_name)
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    logger.propagate = False

    # attach service name to all logs
    def _log_with_service(level, msg, *args, **kwargs):
        extra = kwargs.pop("extra", {})
        extra.setdefault("service", service_name)
        logger._log(level, msg, args, extra=extra)

    logger.service = service_name
    logger.log_with_service = _log_with_service
    return logger

def new_trace_id() -> str:
    return str(uuid.uuid4())
