import asyncio
from contextlib import asynccontextmanager
from threading import Lock

from fastapi import APIRouter, FastAPI, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, Field, ValidationError

from motor_button import SPEED, drive_hardware


class JoystickInput(BaseModel):
    x: float = Field(ge=-1.0, le=1.0)
    y: float = Field(ge=-1.0, le=1.0)


class DriveController:
    def __init__(self, left, right, button):
        self._left = left
        self._right = right
        self._button = button
        self._lock = Lock()
        self._waiting_for_release = button.is_pressed
        self._closed = False
        self.session = asyncio.Lock()
        button.when_released = self._on_button_release

    def apply(self, x: float, y: float):
        # Positive x turns right by increasing left thrust relative to right.
        left = y + x
        right = y - x
        scale = SPEED / max(1.0, abs(left), abs(right))
        with self._lock:
            if self._waiting_for_release or not self._button.is_pressed:
                self._stop_motors()
                return
            self._left.value = left * scale
            self._right.value = right * scale

    def _stop_motors(self):
        try:
            self._left.stop()
        finally:
            self._right.stop()

    def stop(self):
        with self._lock:
            self._stop_motors()

    def _on_button_release(self):
        with self._lock:
            if not self._closed:
                self._waiting_for_release = False
                self._stop_motors()

    def close(self):
        self._button.when_released = None
        with self._lock:
            self._closed = True
            self._stop_motors()


@asynccontextmanager
async def drive_lifespan(app: FastAPI):
    with drive_hardware() as (left, right, button):
        controller = DriveController(left, right, button)
        app.state.drive = controller
        try:
            yield
        finally:
            controller.close()


router = APIRouter(lifespan=drive_lifespan)


@router.websocket("/ws/control")
async def control_websocket(websocket: WebSocket):
    controller = websocket.app.state.drive
    if controller.session.locked():
        await websocket.close(code=1008)
        return

    async with controller.session:
        await websocket.accept()
        try:
            try:
                while True:
                    data = await asyncio.wait_for(websocket.receive_text(), timeout=1.0)
                    joystick = JoystickInput.model_validate_json(data)
                    controller.apply(joystick.x, joystick.y)
            finally:
                controller.stop()
        except (TimeoutError, ValidationError, KeyError):
            await websocket.close(code=1008)
        except WebSocketDisconnect:
            pass
