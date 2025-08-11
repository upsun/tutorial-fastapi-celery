from celery import Celery
import os
from dotenv import load_dotenv
import structlog
from typing import Optional, Dict, Any
import time
import json
from io import BytesIO
from PIL import Image
import base64
import tempfile

load_dotenv()

logger = structlog.get_logger()

app = Celery(
    "tasks",
    broker=os.getenv("CELERY_BROKER_URL", "redis://localhost:6379/0"),
    backend=os.getenv("CELERY_RESULT_BACKEND", "redis://localhost:6379/0")
)

app.conf.update(
    task_serializer='json',
    accept_content=['json'],
    result_serializer='json',
    timezone='UTC',
    enable_utc=True,
    task_track_started=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,
    result_expires=3600,
)

def update_task_progress(task, current: int, total: int, message: str = "Processing..."):
    task.update_state(
        state='PROGRESS',
        meta={
            'current': current,
            'total': total,
            'status': message,
            'progress_percent': int((current / total) * 100) if total > 0 else 0
        }
    )

@app.task(bind=True, name='tasks.process_document_summarize')
def process_document_summarize(self, text: Optional[str], url: Optional[str], task_id: str):
    try:
        logger.info("Starting document summarization", task_id=task_id)
        
        update_task_progress(self, 1, 4, "Initializing document processing...")
        
        if not text and not url:
            raise ValueError("Either text or URL must be provided")
        
        update_task_progress(self, 2, 4, "Loading document content...")
        
        if url:
            import httpx
            response = httpx.get(url, timeout=30)
            response.raise_for_status()
            content = response.text
        else:
            content = text
        
        update_task_progress(self, 3, 4, "Generating summary...")
        
        # Simulate AI processing time
        time.sleep(2)
        
        # Mock summarization (in real implementation, use transformers or OpenAI)
        summary = f"Summary: {content[:200]}..." if len(content) > 200 else f"Summary: {content}"
        word_count = len(content.split())
        
        update_task_progress(self, 4, 4, "Finalizing results...")
        
        result = {
            "task_id": task_id,
            "type": "document_summarize",
            "summary": summary,
            "original_length": len(content),
            "word_count": word_count,
            "processing_time": "2s",
            "timestamp": time.time()
        }
        
        logger.info("Document summarization completed", task_id=task_id, word_count=word_count)
        return result
        
    except Exception as e:
        logger.error("Document summarization failed", task_id=task_id, error=str(e))
        raise

@app.task(bind=True, name='tasks.process_document_analyze')
def process_document_analyze(self, text: Optional[str], url: Optional[str], task_id: str):
    try:
        logger.info("Starting document analysis", task_id=task_id)
        
        update_task_progress(self, 1, 5, "Initializing document analysis...")
        
        if not text and not url:
            raise ValueError("Either text or URL must be provided")
        
        update_task_progress(self, 2, 5, "Loading document content...")
        
        if url:
            import httpx
            response = httpx.get(url, timeout=30)
            response.raise_for_status()
            content = response.text
        else:
            content = text
        
        update_task_progress(self, 3, 5, "Analyzing sentiment...")
        time.sleep(1)
        
        update_task_progress(self, 4, 5, "Extracting key topics...")
        time.sleep(1)
        
        update_task_progress(self, 5, 5, "Generating analysis report...")
        time.sleep(1)
        
        # Mock analysis results
        word_count = len(content.split())
        char_count = len(content)
        sentences = len([s for s in content.split('.') if s.strip()])
        
        result = {
            "task_id": task_id,
            "type": "document_analyze",
            "analysis": {
                "word_count": word_count,
                "character_count": char_count,
                "sentence_count": sentences,
                "sentiment": "neutral",  # Mock sentiment
                "key_topics": ["topic1", "topic2", "topic3"],  # Mock topics
                "complexity_score": min(10, max(1, word_count // 50)),
                "readability": "medium"
            },
            "processing_time": "3s",
            "timestamp": time.time()
        }
        
        logger.info("Document analysis completed", task_id=task_id, word_count=word_count)
        return result
        
    except Exception as e:
        logger.error("Document analysis failed", task_id=task_id, error=str(e))
        raise

@app.task(bind=True, name='tasks.process_image_analyze')
def process_image_analyze(self, image_data: bytes, filename: str, task_id: str):
    try:
        logger.info("Starting image analysis", task_id=task_id, filename=filename)
        
        update_task_progress(self, 1, 4, "Loading image data...")
        
        # Convert bytes to PIL Image
        image = Image.open(BytesIO(image_data))
        
        update_task_progress(self, 2, 4, "Analyzing image properties...")
        
        width, height = image.size
        mode = image.mode
        format_info = image.format if hasattr(image, 'format') else 'Unknown'
        
        update_task_progress(self, 3, 4, "Processing image features...")
        time.sleep(2)  # Simulate AI processing
        
        update_task_progress(self, 4, 4, "Generating analysis report...")
        
        # Mock analysis results
        result = {
            "task_id": task_id,
            "type": "image_analyze",
            "filename": filename,
            "analysis": {
                "dimensions": {"width": width, "height": height},
                "mode": mode,
                "format": format_info,
                "size_bytes": len(image_data),
                "aspect_ratio": round(width / height, 2),
                "detected_objects": ["object1", "object2"],  # Mock detection
                "dominant_colors": ["#FF0000", "#00FF00", "#0000FF"],  # Mock colors
                "quality_score": 8.5,
                "blur_score": 2.1
            },
            "processing_time": "2s",
            "timestamp": time.time()
        }
        
        logger.info("Image analysis completed", task_id=task_id, filename=filename)
        return result
        
    except Exception as e:
        logger.error("Image analysis failed", task_id=task_id, filename=filename, error=str(e))
        raise

@app.task(bind=True, name='tasks.process_image_caption')
def process_image_caption(self, image_data: bytes, filename: str, task_id: str):
    try:
        logger.info("Starting image captioning", task_id=task_id, filename=filename)
        
        update_task_progress(self, 1, 3, "Loading image for captioning...")
        
        # Convert bytes to PIL Image
        image = Image.open(BytesIO(image_data))
        
        update_task_progress(self, 2, 3, "Generating caption...")
        time.sleep(3)  # Simulate AI model processing
        
        update_task_progress(self, 3, 3, "Finalizing caption...")
        
        # Mock caption generation (in real implementation, use vision models)
        mock_captions = [
            "A beautiful landscape with mountains and trees",
            "A person standing in front of a building",
            "An abstract image with various colors and shapes",
            "A close-up photo of an object",
            "A scenic view with natural elements"
        ]
        
        # Simple mock logic based on image properties
        width, height = image.size
        caption_index = (width + height) % len(mock_captions)
        
        result = {
            "task_id": task_id,
            "type": "image_caption",
            "filename": filename,
            "caption": mock_captions[caption_index],
            "confidence": 0.85,
            "alternative_captions": [
                {"text": mock_captions[(caption_index + 1) % len(mock_captions)], "confidence": 0.72},
                {"text": mock_captions[(caption_index + 2) % len(mock_captions)], "confidence": 0.68}
            ],
            "image_info": {
                "dimensions": {"width": width, "height": height},
                "size_bytes": len(image_data)
            },
            "processing_time": "3s",
            "timestamp": time.time()
        }
        
        logger.info("Image captioning completed", task_id=task_id, filename=filename)
        return result
        
    except Exception as e:
        logger.error("Image captioning failed", task_id=task_id, filename=filename, error=str(e))
        raise

if __name__ == '__main__':
    app.start()