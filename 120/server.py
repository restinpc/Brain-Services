"""FastAPI entry point for Brain service 120."""
from pathlib import Path
import sys

from dotenv import load_dotenv
from fastapi import HTTPException

HERE = Path(__file__).resolve().parent
load_dotenv(HERE.parent / ".env")
load_dotenv(HERE / ".env", override=True)
sys.path.insert(1, str(HERE.parent / "shared"))

import model
from brain_framework import build_app, get_service_config

app = build_app(model)


@app.get("/arbitrage/research")
def arbitrage_research():
    try:
        return model.load_report()
    except (OSError, KeyError, ValueError) as err:
        raise HTTPException(status_code=503, detail="Model 120 replay report unavailable") from err


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(get_service_config()["service"]["port"]))
