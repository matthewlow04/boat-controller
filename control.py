
import asyncio
from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, Field, ValidationError

router = APIRouter()


class JoystickInput(BaseModel):
    x: float = Field(ge=-1.0, le=1.0)
    y: float = Field(ge=-1.0, le=1.0)


def handle_joystick(x: float, y: float):
    print(f"Joystick: x={x:.2f}, y={y:.2f}")


@router.websocket("/ws/control")
async def control_websocket(websocket: WebSocket):
    await websocket.accept()
    print("Control connected")

    try:
        while True:
            data = await asyncio.wait_for(
                websocket.receive_json(),
                timeout=1.0
            )

            try:
                joystick = JoystickInput.model_validate(data)
            except ValidationError:
                await websocket.close(code=1008)
                break

            handle_joystick(joystick.x, joystick.y)

    except asyncio.TimeoutError:
        print("Control timed out")
        await websocket.close(code=1008)

    except WebSocketDisconnect:
        print("Control disconnected")

    finally:
        handle_joystick(0.0, 0.0)
