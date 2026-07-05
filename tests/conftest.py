import pathlib
import sys

# Run tests against the source tree without requiring installation.
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "src"))
