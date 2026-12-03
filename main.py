
from fastapi import FastAPI

from boat_perception import router as perception_router
from camera import router as camera_router
from control import router as control_router
from telemetry import router as telemetry_router

app = FastAPI(title="BuildABoat API")

app.include_router(control_router)
app.include_router(camera_router)
app.include_router(perception_router)
app.include_router(telemetry_router)


@app.get("/")
def root():
    return {"message": "Boat server is running"}
