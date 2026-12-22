"""Source checkout entry point for Codex and other stdio clients."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))
from cinema4d_mcp import main

if __name__ == "__main__":
    main()
