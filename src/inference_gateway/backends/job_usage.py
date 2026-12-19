"""Measured tokens as an engine job records them.

Builder Core's own meter names them `input_tokens` and `output_tokens`, and whoever reads the
engine's job events reads those names. The gateway reports under the same names, and still reads
the names it reported under before.
"""

from collections.abc import Mapping

from inference_gateway.core.models import Finished


def quantities(usage: Finished) -> dict[str, int]:
    return {
        "input_tokens": usage.input_tokens,
        "output_tokens": usage.output_tokens,
        "cached_input_tokens": usage.cached_input_tokens,
    }


def measured(recorded: Mapping[str, int]) -> Finished | None:
    """The tokens a job's usage names, or None when it measures something else."""
    for names in (
        ("input_tokens", "output_tokens", "cached_input_tokens"),
        ("prompt_tokens", "completion_tokens", "cached_prompt_tokens"),
    ):
        if names[0] in recorded and names[1] in recorded:
            return Finished(
                "stop", recorded[names[0]], recorded[names[1]], recorded.get(names[2], 0)
            )
    return None
