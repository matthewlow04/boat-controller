import asyncio
import hmac
import logging
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from itertools import count
from pathlib import Path

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from starlette.requests import HTTPConnection

router = APIRouter()
TOKEN_PATH = Path.home() / '.config/boat-controller/camera-token'
ALLOW_UNAUTHENTICATED_PATH = TOKEN_PATH.with_name('camera-allow-unauthenticated')
MAX_FRAME_BYTES = 1_048_576
camera_session = asyncio.Lock()
logger = logging.getLogger(__name__)


def camera_access_allowed(connection: HTTPConnection) -> bool:
    if ALLOW_UNAUTHENTICATED_PATH.is_file():
        return True
    try:
        token = TOKEN_PATH.read_text().strip()
    except OSError:
        return False
    supplied = connection.headers.get('authorization', '')
    return bool(token) and hmac.compare_digest(supplied.encode(), f'Bearer {token}'.encode())


@dataclass(frozen=True)
class CameraFrame:
    id: int
    captured_at_ms: int
    jpeg: bytes


class CameraSource:
    def __init__(self):
        self._lock = asyncio.Lock()
        self._subscribers: set[asyncio.Queue[CameraFrame | None]] = set()
        self._task: asyncio.Task | None = None
        self._ids = count(1)

    @asynccontextmanager
    async def subscribe(self, *, starts_capture=False):
        # Slow viewers skip old frames instead of backing up the camera pipe.
        frames: asyncio.Queue[CameraFrame | None] = asyncio.Queue(maxsize=1)
        async with self._lock:
            self._subscribers.add(frames)
            if starts_capture:
                self._task = asyncio.create_task(self._capture())
        try:
            yield frames
        finally:
            async with self._lock:
                self._subscribers.remove(frames)
                if starts_capture:
                    self._task.cancel()
                    await asyncio.gather(self._task, return_exceptions=True)
                    self._task = None

    def _publish(self, frame: CameraFrame | None):
        for queue in self._subscribers:
            if queue.full():
                queue.get_nowait()
            queue.put_nowait(frame)

    async def _capture(self):
        try:
            async with managed_process(
                'rpicam-vid', '--nopreview', '--timeout', '0',
                '--mode', '2304:1296:10:P', '--width', '640', '--height', '360',
                '--framerate', '15', '--codec', 'mjpeg', '--output', '-',
            ) as capture:
                while True:
                    jpeg = await asyncio.wait_for(capture.stdout.readuntil(b'\xff\xd9'), timeout=8)
                    start = jpeg.find(b'\xff\xd8\xff')
                    if start >= 0:
                        self._publish(CameraFrame(next(self._ids), time.time_ns() // 1_000_000, jpeg[start:]))
        except (OSError, asyncio.IncompleteReadError, asyncio.LimitOverrunError, TimeoutError):
            logger.exception('Camera capture stopped')
        finally:
            self._publish(None)


camera_source = CameraSource()


@asynccontextmanager
async def managed_process(*args, stdin=None):
    launch = asyncio.create_task(asyncio.create_subprocess_exec(
        *args, stdin=stdin, stdout=asyncio.subprocess.PIPE, limit=MAX_FRAME_BYTES,
    ))
    try:
        # If the viewer leaves during startup, still reap the child once it exists.
        yield await asyncio.shield(launch)
    finally:
        if not launch.done():
            await asyncio.gather(launch, return_exceptions=True)
        if not launch.cancelled() and launch.exception() is None:
            process = launch.result()
            if process.returncode is None:
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
            await process.communicate()


async def wait_for_disconnect(websocket: WebSocket):
    while (await websocket.receive())['type'] != 'websocket.disconnect':
        pass


async def stream_until_disconnect(websocket: WebSocket, send):
    sender = asyncio.create_task(send)
    listener = asyncio.create_task(wait_for_disconnect(websocket))
    try:
        done, _ = await asyncio.wait({sender, listener}, return_when=asyncio.FIRST_COMPLETED)
        if listener not in done:
            await sender
    except WebSocketDisconnect:
        pass
    finally:
        sender.cancel()
        listener.cancel()
        await asyncio.gather(sender, listener, return_exceptions=True)


async def send_camera_frames(websocket: WebSocket):
    async with camera_source.subscribe() as frames:
        while (frame := await frames.get()) is not None:
            await websocket.send_bytes(frame.jpeg)
    await websocket.close(code=1011, reason='The camera stopped producing frames.')


@router.websocket('/ws/camera')
async def camera_websocket(websocket: WebSocket):
    if not camera_access_allowed(websocket):
        await websocket.close(code=1008)
        return
    if camera_session.locked():
        await websocket.accept()
        await websocket.close(code=1013, reason='The camera is already in use.')
        return

    async with camera_session:
        await websocket.accept()
        await stream_until_disconnect(websocket, send_camera_frames(websocket))
