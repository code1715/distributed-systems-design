"""Config Server - in-memory service registry."""

import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI(title="Config Server")

registry: dict[str, list[str]] = {}


class Registration(BaseModel):
    name: str
    url: str


@app.post("/register", status_code=201)
def register(reg: Registration):
    registry.setdefault(reg.name, [])
    if reg.url not in registry[reg.name]:
        registry[reg.name].append(reg.url)
    print(f"[CONFIG] Registered {reg.name} @ {reg.url} | all: {registry[reg.name]}")
    return {"status": "registered", "name": reg.name, "url": reg.url}


@app.get("/services/{name}")
def get_service(name: str):
    urls = registry.get(name, [])
    if not urls:
        raise HTTPException(status_code=404, detail=f"No instances registered for '{name}'")
    return {"name": name, "urls": urls}


@app.get("/services")
def get_all():
    return {"registry": registry}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8085)
