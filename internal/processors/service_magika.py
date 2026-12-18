"""Long-lived helper of the "magika" service (internal/processors/service.go).

One request per line on stdin, {"id": N, "path": "..."}; one answer per line on
stdout, {"id": N, "output": <what `magika --json PATH` prints>} or
{"id": N, "error": "..."}. The first line is {"ready": true}. Nothing else is ever
written to stdout: anything a library prints goes to stderr. The helper reads the
file it is given and nothing else, writes nothing and opens no socket.

The answer is the document the magika command line prints for that file, so the
processor's json_pointer and metadata_prefix apply unchanged: the model is the same,
and the score is cut to three decimals the way the command line cuts it.
"""
import json
import os
import sys
from pathlib import Path

REAL_STDOUT = sys.stdout
sys.stdout = sys.stderr


def emit(doc):
    REAL_STDOUT.write(json.dumps(doc, separators=(",", ":")) + "\n")
    REAL_STDOUT.flush()


def fail(why):
    sys.stderr.write("magika service: %s\n" % why)
    sys.stderr.flush()
    sys.exit(3)


try:
    import numpy as np
    import onnxruntime as rt
    from magika import Magika
except Exception as e:  # not installed: the server falls back to the command
    fail("cannot import magika: %r" % (e,))

THREADS = max(1, int(os.environ.get("CAFI_SERVICE_THREADS", "1")))


def session_with_capped_threads(self):
    # One inference at a time per helper: more threads than that only fight the other workers for the CPU.
    rt.disable_telemetry_events()
    options = rt.SessionOptions()
    options.intra_op_num_threads = THREADS
    options.inter_op_num_threads = 1
    options.execution_mode = rt.ExecutionMode.ORT_SEQUENTIAL
    return rt.InferenceSession(self._model_path, sess_options=options, providers=["CPUExecutionProvider"])


try:
    if hasattr(Magika, "_init_onnx_session"):
        Magika._init_onnx_session = session_with_capped_threads
    MAGIKA = Magika()
except Exception as e:
    fail("cannot load the model: %r" % (e,))

F32 = np.float32


def content_type(info):
    return {
        "description": info.description,
        "extensions": list(info.extensions),
        "group": info.group,
        "is_text": bool(info.is_text),
        "label": str(info.label),
        "mime_type": info.mime_type,
    }


def cut_score(score):
    # The command line gives the score cut (not rounded) to three decimals, as a 32-bit float.
    return float(np.floor(F32(score) * F32(1000)) / F32(1000))


def identify(path):
    result = MAGIKA.identify_path(Path(path))
    status = getattr(result.status, "value", str(result.status))
    if status != "ok":
        raise ValueError("status %s" % status)
    prediction = result.prediction
    return [{
        "path": path,
        "result": {
            "status": "ok",
            "value": {
                "dl": content_type(prediction.dl),
                "output": content_type(prediction.output),
                "score": cut_score(prediction.score),
            },
        },
    }]


emit({"ready": True})
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        request = json.loads(line)
        request_id = request["id"]
    except Exception:
        fail("unreadable request")
    try:
        emit({"id": request_id, "output": identify(request["path"])})
    except Exception as e:
        emit({"id": request_id, "error": "%s: %s" % (type(e).__name__, e)})
