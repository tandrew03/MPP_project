import os
import sys
from pathlib import Path

def load():
    root = Path(os.environ["MPP_ACOUSTIC_ROOT"]).expanduser().resolve()
    sys.path[:0] = [str(root), str(root / "acoustic")]

    import torch
    from acoustic.infer_stream import load_model, run_inference

    # location of model checkpoint relative to MPP_ACOUSTIC_ROOT
    checkpoint = root / "checkpoints" / "v4_full" / "best.pt"
    device = torch.device("cpu")
    # runs once per process, before timed requests
    model = load_model(checkpoint, device)

    def infer(path):
        windows = run_inference(model, path, device)
        if not windows:
            raise ValueError(f"No windows found in {path}")

    # Returned function keeps access to the model
    return infer