import asyncio
import json
import logging
import sqlite3
import struct
from contextlib import asynccontextmanager, contextmanager, suppress
from pathlib import Path
from typing import Literal
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Query, Request, Response, WebSocket
from pydantic import BaseModel

from camera import camera_access_allowed, camera_source, managed_process, stream_until_disconnect

from litter_archive import LitterArchive, LitterTracker

logger = logging.getLogger(__name__)
archive = LitterArchive()
PERCEPTION_HOME = Path.home() / 'syde461-perception'
WORKER_PYTHON = PERCEPTION_HOME / '.venv-verified/bin/python'
WEIGHTS = PERCEPTION_HOME / 'YOLO11n_FloW_matched_control_best.pt'
WORKER = Path(__file__).with_name('yolo_worker.py')
CONFIDENCE_CUTOFF = 0.61
FRAME_LENGTH = struct.Struct('!I')
viewer = asyncio.Lock()


class DetectionState:
    def __init__(self):
        self.session_id = uuid4().hex
        self.revision = 0
        self.source_status = 'idle'
        self.frame_id = None
        self.inference_error = None

    def update(self, status: str, *, frame_id=None, error=None):
        self.revision += 1
        self.source_status = status
        self.frame_id = frame_id
        self.inference_error = error

    def event(self, kind='navigation_state'):
        return {
            'type': kind, 'version': 1, 'session_id': self.session_id,
            'revision': self.revision, 'source_status': self.source_status,
            'frame_id': self.frame_id, 'confidence_cutoff': CONFIDENCE_CUTOFF,
            'motor_control': False, 'inference_error': self.inference_error,
            'navigation': {
                'mode': 'detection', 'state': 'detecting', 'command': None,
                'proposal_id': None, 'target_detection_id': None, 'target_lost': False,
            },
        }


state = DetectionState()


class DetectionFeed:
    def __init__(self):
        self._video = set()
        self._detections = set()
        self._latest_detection = None
        self.latest_litter = None

    @contextmanager
    def subscribe(self, *, detections_only=False):
        queue = asyncio.Queue(maxsize=1)
        subscribers = self._detections if detections_only else self._video
        subscribers.add(queue)
        if detections_only and self._latest_detection is not None:
            queue.put_nowait((self._latest_detection, None))
        elif not detections_only:
            queue.put_nowait((state.event(), None))
        try:
            yield queue
        finally:
            subscribers.remove(queue)

    @staticmethod
    def _broadcast(subscribers, message):
        for queue in subscribers:
            if queue.full():
                queue.get_nowait()
            queue.put_nowait(message)

    def publish(self, event, jpeg=None):
        self._broadcast(self._video, (event, jpeg))
        if event.get('detections'):
            self._latest_detection = event
            self._broadcast(self._detections, (event, None))


feed = DetectionFeed()


async def run_inference():
    while True:
        state.update('starting')
        feed.publish(state.event())
        try:
            await detect_frames()
        except (OSError, EOFError, ValueError, TimeoutError):
            logger.exception('Live perception stopped; retrying')
            state.update('error', error='Live YOLO processing stopped. Retrying on the Pi.')
            feed.publish(state.event())
            await asyncio.sleep(3)


class PerceptionSessions:
    """Run inference while at least one camera-enabled app is connected."""

    def __init__(self):
        self._lock = asyncio.Lock()
        self._clients = 0
        self._inference = None

    @asynccontextmanager
    async def camera_enabled(self):
        async with self._lock:
            if not self._clients:
                self._inference = asyncio.create_task(run_inference())
            self._clients += 1
        try:
            yield
        finally:
            async with self._lock:
                self._clients -= 1
                if not self._clients:
                    self._inference.cancel()
                    with suppress(asyncio.CancelledError):
                        await self._inference
                    self._inference = None
                    state.update('idle')
                    feed.publish(state.event())


sessions = PerceptionSessions()
router = APIRouter()


class ModeRequest(BaseModel):
    mode: Literal['detection', 'navigation']


def require_access(request: Request):
    if not camera_access_allowed(request):
        raise HTTPException(403, detail='Camera access key required.')


@router.get('/perception/status')
async def perception_status(request: Request):
    require_access(request)
    return state.event()


@router.get('/perception/litter')
def litter_history(
    request: Request, before: int | None = Query(None, ge=1),
    limit: int = Query(25, ge=1, le=100), since_ms: int | None = Query(None, ge=0),
):
    require_access(request)
    return archive.page(before, limit, since_ms=since_ms)


@router.get('/perception/litter/{identifier}/image')
def litter_image(identifier: int, request: Request):
    require_access(request)
    jpeg = archive.photo(identifier)
    if jpeg is None:
        raise HTTPException(404, detail='Snapshot not found.')
    return Response(jpeg, media_type='image/jpeg', headers={'Cache-Control': 'private, max-age=3600'})


@router.post('/perception/mode')
async def perception_mode(request: Request, update: ModeRequest):
    require_access(request)
    if update.mode != 'detection':
        raise HTTPException(409, detail='This Pi deployment supports Detection only.')
    return state.event()


async def detect_frames():
    if not WORKER_PYTHON.is_file() or not WEIGHTS.is_file():
        raise FileNotFoundError('The YOLO environment or checkpoint is missing')
    tracker = LitterTracker()
    async with camera_source.subscribe(starts_capture=True) as frames, managed_process(
        str(WORKER_PYTHON), '-B', str(WORKER), str(WEIGHTS), str(CONFIDENCE_CUTOFF),
        stdin=asyncio.subprocess.PIPE,
    ) as worker:
        while (frame := await frames.get()) is not None:
            worker.stdin.write(FRAME_LENGTH.pack(len(frame.jpeg)) + frame.jpeg)
            await worker.stdin.drain()
            reply = await asyncio.wait_for(worker.stdout.readline(), timeout=20)
            if not reply:
                raise EOFError('YOLO exited without returning detections')
            result = json.loads(reply)
            ready = tracker.update(result['detections'], frame.captured_at_ms)
            if ready:
                try:
                    feed.latest_litter = await asyncio.to_thread(
                        archive.save, [track.detection for track in ready], frame.captured_at_ms, frame.jpeg,
                    )
                    for track in ready:
                        track.captured = True
                except (OSError, sqlite3.Error):
                    logger.exception('Could not save litter snapshot')
            state.update('streaming', frame_id=frame.id)
            feed.publish({
                **state.event('perception_frame'),
                'captured_at_ms': frame.captured_at_ms,
                'latest_litter': feed.latest_litter,
                **result,
            }, frame.jpeg)
    raise EOFError('The camera stopped producing frames')


async def send_events(websocket: WebSocket, *, detections_only=False):
    with feed.subscribe(detections_only=detections_only) as queue:
        while True:
            event, jpeg = await queue.get()
            await websocket.send_json(event)
            if jpeg is not None:
                await websocket.send_bytes(jpeg)


@router.websocket('/ws/detections')
async def detections_websocket(websocket: WebSocket):
    if not camera_access_allowed(websocket):
        await websocket.close(code=1008)
        return
    await websocket.accept()
    if websocket.query_params.get('camera') == 'on':
        async with sessions.camera_enabled():
            await stream_until_disconnect(websocket, send_events(websocket, detections_only=True))
    else:
        await stream_until_disconnect(websocket, send_events(websocket, detections_only=True))


@router.websocket('/ws/perception')
async def perception_websocket(websocket: WebSocket):
    if not camera_access_allowed(websocket):
        await websocket.close(code=1008)
        return
    if viewer.locked():
        await websocket.accept()
        await websocket.close(code=1013, reason='Perception already has a viewer.')
        return
    async with viewer:
        await websocket.accept()
        await stream_until_disconnect(websocket, send_events(websocket))
