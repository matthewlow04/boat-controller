import argparse
import json
import struct
import sys
from contextlib import redirect_stdout

FRAME_LENGTH = struct.Struct('!I')
MAX_FRAME_BYTES = 1_048_576


def run(weights: str, cutoff: float):
    frames = sys.stdin.buffer
    replies = sys.stdout.buffer
    # Ultralytics can write informational text during import and prediction.
    with redirect_stdout(sys.stderr):
        import cv2
        import numpy as np
        import torch
        from ultralytics import YOLO

        torch.set_num_threads(2)
        cv2.setNumThreads(1)
        model = YOLO(weights, task='detect')

        while header := frames.read(FRAME_LENGTH.size):
            (length,) = FRAME_LENGTH.unpack(header)
            if not 0 < length <= MAX_FRAME_BYTES:
                raise ValueError('Invalid JPEG length')
            jpeg = frames.read(length)
            if len(jpeg) != length:
                raise EOFError('Incomplete JPEG')
            image = cv2.imdecode(np.frombuffer(jpeg, dtype=np.uint8), cv2.IMREAD_COLOR)
            if image is None:
                raise ValueError('Cannot decode camera JPEG')
            result = model.predict(
                image, imgsz=640, conf=cutoff, iou=0.70, max_det=100,
                device='cpu', verbose=False,
            )[0]
            detections = []
            for identifier, (box, confidence, class_id) in enumerate(zip(
                result.boxes.xyxy.tolist(), result.boxes.conf.tolist(), result.boxes.cls.tolist(),
            )):
                detections.append({
                    'id': identifier, 'label': result.names[int(class_id)],
                    'confidence': confidence, 'box_xyxy': box,
                })
            height, width = image.shape[:2]
            response = {'width': width, 'height': height, 'detections': detections}
            replies.write(json.dumps(response, allow_nan=False).encode() + b'\n')
            replies.flush()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('weights')
    parser.add_argument('cutoff', type=float)
    args = parser.parse_args()
    run(args.weights, args.cutoff)
