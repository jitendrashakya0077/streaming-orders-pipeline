"""Job configuration, in one place, so a run is reproducible from its flags."""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class JobConfig:
    input_path: str
    output_root: str
    window: str = "5 minutes"
    allowed_lateness: str = "10 minutes"
    max_files_per_trigger: int | None = None
    trigger_mode: str = "available_now"  # or "processing_time"
    processing_time: str = "30 seconds"

    @property
    def windows_path(self) -> str:
        return os.path.join(self.output_root, "windows")

    @property
    def running_path(self) -> str:
        return os.path.join(self.output_root, "running_totals.json")

    @property
    def dead_letter_path(self) -> str:
        return os.path.join(self.output_root, "dead_letter")

    def checkpoint(self, name: str) -> str:
        return os.path.join(self.output_root, "_checkpoints", name)
