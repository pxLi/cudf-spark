# Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""Isolate fork identity from the production gate; use the real Actions job outcome."""
import json
import os
from pathlib import Path
import sys
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "gpu-ci"))
import copied

revision = {"merge": "a5341fb5a7e3720e9dc9d458c4ec86114755c774", "branch": "main"}
os.environ["PLAN"] = json.dumps({"result": "success", "outputs": {
    **revision, "registered": "false", "attempt": "1",
    "matrix": json.dumps({"include": [{"kind": "integration", "group": "it-212-2"}]}),
}})
with patch.object(copied, "revision", return_value=revision):
    copied.result()
