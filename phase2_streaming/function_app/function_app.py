import json
import logging
import azure.functions as func
from validation import validate_line

app = func.FunctionApp()


@app.blob_trigger(arg_name="blob", path="streamingsink/{name}", connection="StreamingStorage")
def validate_window(blob: func.InputStream):
    for line_no, line in enumerate(blob.read().decode("utf-8-sig").splitlines(), 1):
        if not line.strip():
            continue
        try:
            result = validate_line(line)
        except (ValueError, TypeError, KeyError, AttributeError):
            logging.exception("Invalid NDJSON blob=%s line=%d", blob.name, line_no)
            continue
        result.update(blob=blob.name, line=line_no)
        logger = logging.warning if result["alert"] else logging.info
        logger(json.dumps(result))
