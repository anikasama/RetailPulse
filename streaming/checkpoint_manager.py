
"""
Local checkpoint utilities for RetailPulse.
"""

import json

from pathlib import Path


class CheckpointManager:
    """Stores and retrieves JSON checkpoint information."""

    def __init__(self, checkpoint_dir: Path):

        self.checkpoint_dir = Path(checkpoint_dir)

        self.checkpoint_dir.mkdir(
            parents=True,
            exist_ok=True,
        )

    def save(self, name: str, state: dict) -> Path:
        """Save checkpoint state."""

        if not name or Path(name).name != name:
            raise ValueError(
                "Checkpoint name must be a filename."
            )

        checkpoint_path = (
            self.checkpoint_dir / f"{name}.json"
        )

        temporary_path = checkpoint_path.with_suffix(".tmp")

        with temporary_path.open(
            "w",
            encoding="utf-8",
        ) as file:

            json.dump(
                state,
                file,
                indent=4,
            )

        temporary_path.replace(checkpoint_path)

        return checkpoint_path

    def load(self, name: str) -> dict | None:
        """Load checkpoint state if it exists."""

        if not name or Path(name).name != name:
            raise ValueError(
                "Checkpoint name must be a filename."
            )

        checkpoint_path = (
            self.checkpoint_dir / f"{name}.json"
        )

        if not checkpoint_path.exists():
            return None

        with checkpoint_path.open(
            "r",
            encoding="utf-8",
        ) as file:

            return json.load(file)
