"""BR8 uses the same durable input path with a separate forecast checkpoint."""
from material_shortage import run


if __name__ == "__main__":
    run(include_forecast=True)
