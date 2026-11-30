
import asyncio
import random

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

router = APIRouter()


def generate_telemetry():
    return {
        "value1": str(random.randint(0, 100)),
        "value2": str(random.randint(0, 100)),
        "value3": str(random.randint(0, 100))
    }


@router.websocket("/ws/telemetry")
async def telemetry_websocket(websocket: WebSocket):
    await websocket.accept()
    print("Telemetry connected")

    try:
        while True:
            data = generate_telemetry()

            await websocket.send_json(data)

            print("Sent telemetry:", data)

            await asyncio.sleep(1.0)

    except (WebSocketDisconnect, OSError):
        print("Telemetry disconnected")
