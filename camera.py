import asyncio
import hmac
from pathlib import Path

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

router = APIRouter()
TOKEN_PATH = Path.home() / '.config/boat-controller/camera-token'
ALLOW_UNAUTHENTICATED_PATH = TOKEN_PATH.with_name('camera-allow-unauthenticated')
MAX_FRAME_BYTES = 1_048_576
camera_session = asyncio.Lock()


def authorized(websocket: WebSocket) -> bool:
    try:
        token = TOKEN_PATH.read_text().strip()
    except OSError:
        return False
    supplied = websocket.headers.get('authorization', '')
    return bool(token) and hmac.compare_digest(supplied.encode(), f'Bearer {token}'.encode())


async def send_frames(websocket: WebSocket, frames: asyncio.StreamReader):
    while True:
        frame = await asyncio.wait_for(frames.readuntil(b'\xff\xd9'), timeout=8)
        start = frame.find(b'\xff\xd8\xff')
        if start >= 0:
            await websocket.send_bytes(frame[start:])


async def wait_for_disconnect(websocket: WebSocket):
    while (await websocket.receive())['type'] != 'websocket.disconnect':
        pass


@router.websocket('/ws/camera')
async def camera_websocket(websocket: WebSocket):
    if not ALLOW_UNAUTHENTICATED_PATH.is_file() and not authorized(websocket):
        await websocket.close(code=1008)
        return
    if camera_session.locked():
        await websocket.accept()
        await websocket.close(code=1013, reason='The camera is already in use.')
        return

    async with camera_session:
        await websocket.accept()
        try:
            capture = await asyncio.create_subprocess_exec(
                'rpicam-vid', '--nopreview', '--timeout', '0',
                # This IMX708 mode covers the whole sensor; 1536x864 crops it.
                '--mode', '2304:1296:10:P',
                '--width', '640', '--height', '360', '--framerate', '15',
                '--codec', 'mjpeg', '--output', '-',
                stdout=asyncio.subprocess.PIPE, limit=MAX_FRAME_BYTES,
            )
        except OSError:
            await websocket.close(code=1011, reason='Camera capture could not start.')
            return

        sender = asyncio.create_task(send_frames(websocket, capture.stdout))
        listener = asyncio.create_task(wait_for_disconnect(websocket))
        try:
            done, _ = await asyncio.wait({sender, listener}, return_when=asyncio.FIRST_COMPLETED)
            if listener not in done:
                await sender
        except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, TimeoutError):
            try:
                await websocket.close(code=1011, reason='The camera stopped producing frames.')
            except WebSocketDisconnect:
                pass
        except WebSocketDisconnect:
            pass
        finally:
            sender.cancel()
            listener.cancel()
            await asyncio.gather(sender, listener, return_exceptions=True)
            if capture.returncode is None:
                try:
                    capture.kill()
                except ProcessLookupError:
                    pass
            await capture.communicate()
