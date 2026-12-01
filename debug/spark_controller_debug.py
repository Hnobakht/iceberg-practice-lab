"""Optional lab-only debugger entrypoint; forward all arguments to the real controller."""

import os
import runpy
from pathlib import Path


if __name__ == "__main__":
    if os.getenv("MTN_SPARK_DEBUG_WAIT", "false").lower() == "true":
        import debugpy

        debugpy.listen(("0.0.0.0", 5678))
        print("Waiting for IDE debugger on port 5678", flush=True)
        debugpy.wait_for_client()
    runpy.run_path(str(Path(__file__).with_name("spark_controller.py")), run_name="__main__")
