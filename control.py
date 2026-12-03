import asyncio
from contextlib import asynccontextmanager

from fastapi import APIRouter, FastAPI, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, Field, StrictBool, ValidationError

from motor_button import SPEED, drive_motors


class JoystickInput(BaseModel):
    x: float = Field(ge=-1.0, le=1.0)
    y: float = Field(ge=-1.0, le=1.0)
    enabled: StrictBool = False


class DriveController:
    def __init__(self, left, right):
        self._left = left
        self._right = right
        self.session = asyncio.Lock()

    def apply(self, x: float, y: float):
        # Positive x turns right by increasing left thrust relative to right.
        left = y + x
        right = y - x
        scale = SPEED / max(1.0, abs(left), abs(right))
        self._left.value = left * scale
        self._right.value = right * scale

    def stop(self):
        try:
            self._left.stop()
        finally:
            self._right.stop()

@asynccontextmanager
async def drive_lifespan(app: FastAPI):
    with drive_motors() as (left, right):
        controller = DriveController(left, right)
        app.state.drive = controller
        try:
            yield
        finally:
            controller.stop()


router = APIRouter(lifespan=drive_lifespan)


@router.websocket("/ws/control")
async def control_websocket(websocket: WebSocket):
    controller = websocket.app.state.drive
    if controller.session.locked():
        await websocket.close(code=1008)
        return

    async with controller.session:
        await websocket.accept()
        armed = False
        try:
            try:
                while True:
                    data = await asyncio.wait_for(websocket.receive_text(), timeout=1.0)
                    joystick = JoystickInput.model_validate_json(data)
                    if not joystick.enabled:
                        armed = False
                        controller.stop()
                    elif joystick.x == 0 and joystick.y == 0:
                        # Require a centered joystick after connection or switching power on.
                        armed = True
                        controller.stop()
                    elif armed:
                        controller.apply(joystick.x, joystick.y)
            finally:
                controller.stop()
        except (TimeoutError, ValidationError, KeyError):
            await websocket.close(code=1008)
        except WebSocketDisconnect:
            pass
