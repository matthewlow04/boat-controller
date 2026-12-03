import json
import os
from io import BytesIO
from math import ceil, floor
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path


@dataclass
class LitterTrack:
    detection: dict
    first_seen_ms: int
    last_seen_ms: int
    captured: bool = False


class LitterTracker:
    """Capture once a matching object is still visible after the initial delay."""

    def __init__(self, capture_delay_ms=1000):
        self.capture_delay_ms = capture_delay_ms
        self._tracks = []

    def update(self, detections, captured_at_ms):
        self._tracks = [
            track for track in self._tracks if captured_at_ms - track.last_seen_ms <= 5000
        ]
        candidates = []
        for track_index, track in enumerate(self._tracks):
            previous = track.detection
            for detection_index, detection in enumerate(detections):
                if previous['label'] == detection['label']:
                    score = overlap(previous['box_xyxy'], detection['box_xyxy'])
                    if score >= 0.30:
                        candidates.append((score, track_index, detection_index))
        matched_tracks = set()
        matched_detections = set()
        ready = []
        for _, track_index, detection_index in sorted(candidates, reverse=True):
            if track_index in matched_tracks or detection_index in matched_detections:
                continue
            track = self._tracks[track_index]
            track.detection = detections[detection_index]
            track.last_seen_ms = captured_at_ms
            matched_tracks.add(track_index)
            matched_detections.add(detection_index)
            if not track.captured and captured_at_ms - track.first_seen_ms >= self.capture_delay_ms:
                ready.append(track)
        self._tracks.extend(
            LitterTrack(detection, captured_at_ms, captured_at_ms)
            for index, detection in enumerate(detections) if index not in matched_detections
        )
        return ready


def overlap(a, b):
    intersection = max(0, min(a[2], b[2]) - max(a[0], b[0])) * max(0, min(a[3], b[3]) - max(a[1], b[1]))
    union = (a[2] - a[0]) * (a[3] - a[1]) + (b[2] - b[0]) * (b[3] - b[1]) - intersection
    return intersection / union if union > 0 else 0


class LitterArchive:
    def __init__(self, path=None):
        self.path = path or Path.home() / '.local/share/boat-controller/litter.sqlite3'

    def _connect(self):
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.close(os.open(self.path, os.O_CREAT | os.O_RDWR, 0o600))
        database = sqlite3.connect(self.path)
        database.row_factory = sqlite3.Row
        try:
            database.execute('''CREATE TABLE IF NOT EXISTS captures (
                id INTEGER PRIMARY KEY,
                captured_at_ms INTEGER NOT NULL,
                label TEXT NOT NULL,
                confidence REAL NOT NULL,
                box_xyxy TEXT NOT NULL,
                jpeg BLOB NOT NULL
            )''')
        except sqlite3.Error:
            database.close()
            raise
        return database

    def save(self, detections, captured_at_ms, jpeg):
        with closing(self._connect()) as database, database:
            latest = None
            for item in detections:
                identifier = database.execute(
                    '''INSERT INTO captures (captured_at_ms, label, confidence, box_xyxy, jpeg)
                       VALUES (?, ?, ?, ?, ?)''',
                    (captured_at_ms, item['label'], item['confidence'], json.dumps(item['box_xyxy']), jpeg),
                ).lastrowid
                latest = {
                    'id': identifier, 'captured_at_ms': captured_at_ms, 'label': item['label'],
                    'confidence': item['confidence'], 'box_xyxy': item['box_xyxy'],
                }
            return latest

    def page(self, before, limit, *, since_ms=None):
        with closing(self._connect()) as database:
            rows = database.execute(
                '''SELECT id, captured_at_ms, label, confidence, box_xyxy FROM captures
                   WHERE (? IS NULL OR id < ?) AND (? IS NULL OR captured_at_ms >= ?)
                   ORDER BY id DESC LIMIT ?''',
                (before, before, since_ms, since_ms, limit + 1),
            ).fetchall()
        items = []
        for row in rows[:limit]:
            item = dict(row)
            item['box_xyxy'] = json.loads(item['box_xyxy'])
            items.append(item)
        return {'items': items, 'next_before': items[-1]['id'] if len(rows) > limit else None}

    def photo(self, identifier):
        with closing(self._connect()) as database:
            row = database.execute('SELECT jpeg, box_xyxy FROM captures WHERE id = ?', (identifier,)).fetchone()
        if row is None:
            return None

        from PIL import Image

        left, top, right, bottom = json.loads(row['box_xyxy'])
        pad_x = (right - left) * 0.12
        pad_y = (bottom - top) * 0.12
        with Image.open(BytesIO(row['jpeg'])) as frame:
            bounds = (
                max(0, floor(left - pad_x)), max(0, floor(top - pad_y)),
                min(frame.width, ceil(right + pad_x)), min(frame.height, ceil(bottom + pad_y)),
            )
            if bounds[2] <= bounds[0] or bounds[3] <= bounds[1]:
                return None
            output = BytesIO()
            frame.crop(bounds).save(output, format='JPEG', quality=88)
            return output.getvalue()
