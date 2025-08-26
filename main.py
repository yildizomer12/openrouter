from quart import Quart, request, Response
import aiohttp
import json
import time
import asyncio
import platform
import signal
from aiohttp import ClientTimeout, TCPConnector
import logging
from datetime import datetime
from itertools import cycle
from typing import List, Optional, Dict, Any
from hypercorn.config import Config
from hypercorn.asyncio import serve
from pynput import keyboard
import ujson
from concurrent.futures import ThreadPoolExecutor
from cachetools import TTLCache
from dataclasses import dataclass
from aiohttp import ClientSession

# Windows için event loop politikasını ayarlama
if platform.system() == 'Windows':
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

DEBUG_MODE = True
CURRENT_MODEL = "openai/gpt-oss-20b:free"

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler('api.log')
    ]
)
logger = logging.getLogger(__name__)

app = Quart(__name__)

MODELS = {
    "1": "openai/gpt-oss-20b:free"
}

thread_pool = ThreadPoolExecutor(max_workers=4)

# Basit cache sistemi
CACHE_TTL = 300
response_cache = TTLCache(maxsize=1000, ttl=CACHE_TTL)

# Signal handler için global değişken
shutdown_event = asyncio.Event()

@dataclass
class SessionConfig:
    timeout: ClientTimeout = ClientTimeout(total=30, connect=10)
    max_connections: int = 200
    ttl_dns_cache: int = 300

session_config = SessionConfig()

# Track Alt key state
alt_pressed = False

def on_press(key):
    global CURRENT_MODEL, alt_pressed
    try:
        if key == keyboard.Key.alt_l or key == keyboard.Key.alt:
            alt_pressed = True
            return

        if alt_pressed and hasattr(key, 'char'):
            k = key.char
            if k in MODELS:
                CURRENT_MODEL = MODELS[k]
                print(f"\nModel changed to: {CURRENT_MODEL}")
                logger.info(f"Model switched to: {CURRENT_MODEL}")
    except Exception as e:
        logger.error(f"Keyboard handler error: {e}")

def on_release(key):
    global alt_pressed
    if key == keyboard.Key.alt_l or key == keyboard.Key.alt:
        alt_pressed = False

keyboard_listener = keyboard.Listener(on_press=on_press, on_release=on_release)
keyboard_listener.start()

class EnhancedAPIKeyManager:
    def __init__(self, api_keys: List[str]):
        self.api_keys = api_keys
        try:
            with open('last_index.txt', 'r') as f:
                self.current_key_index = int(f.read().strip())
        except FileNotFoundError:
            self.current_key_index = 0

        self.key_cycle = cycle(api_keys[self.current_key_index:] + api_keys[:self.current_key_index])
        self.request_counts = {key: 0 for key in api_keys}
        self.sessions = {}
        
    async def initialize(self):
        for key in self.api_keys:
            await self.create_session(key)
    
    async def create_session(self, api_key: str):
        if api_key not in self.sessions:
            connector = TCPConnector(
                limit=session_config.max_connections,
                ttl_dns_cache=session_config.ttl_dns_cache,
                use_dns_cache=True
            )
            
            self.sessions[api_key] = ClientSession(
                connector=connector,
                timeout=session_config.timeout,
                json_serialize=ujson.dumps,
                headers={
                    "Accept": "application/json",
                    "Content-Type": "application/json",
                    "Connection": "keep-alive",
                    "Authorization": f"Bearer {api_key}"
                }
            )
    
    async def get_session(self, api_key: str) -> ClientSession:
        if api_key not in self.sessions:
            await self.create_session(api_key)
        return self.sessions[api_key]
        
    def get_next_key(self) -> str:
        key = next(self.key_cycle)
        self.current_key_index = (self.current_key_index + 1) % len(self.api_keys)
        self.request_counts[key] += 1
        
        try:
            with open('last_index.txt', 'w') as f:
                f.write(str(self.current_key_index))
        except Exception as e:
            logger.error(f"Error saving last index: {e}")
            
        return key
    
    async def close_all(self):
        try:
            with open('last_index.txt', 'w') as f:
                f.write(str(self.current_key_index))
        except Exception as e:
            logger.error(f"Error saving last index during shutdown: {e}")
            
        for session in self.sessions.values():
            try:
                await session.close()
            except Exception as e:
                logger.error(f"Error closing session: {e}")
                continue

API_KEYS = [
    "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",
    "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",
    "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",
    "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",
    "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",
    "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",
    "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",
    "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",
    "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",
    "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",
    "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",
    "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",
    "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",
    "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",
    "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"
]

key_manager = EnhancedAPIKeyManager(API_KEYS)

def get_cache_key(payload: dict) -> str:
    cache_dict = {
        'model': payload['model'],
        'messages': payload['messages'],
        'temperature': payload.get('temperature', 0.7)
    }
    return ujson.dumps(cache_dict, sort_keys=True)

async def format_stream_data(content: str) -> Optional[str]:
    if not content or not content.strip():
        return None

    content = content.strip()
    
    if content.startswith('data: '):
        content = content[6:]
    
    if content == '[DONE]':
        return 'data: [DONE]\n\n'
        
    if 'OPENROUTER PROCESSING' in content:
        return None
    
    try:
        parsed = ujson.loads(content)
        return f"data: {content}\n\n" if parsed and 'choices' in parsed else None
    except Exception:
        return None

async def cleanup():
    logger.info("Cleaning up resources...")
    await key_manager.close_all()
    keyboard_listener.stop()
    logger.info("Cleanup completed.")

async def shutdown_handler(signal_name):
    logger.info(f"Received exit signal {signal_name}")
    await cleanup()
    
    tasks = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
    for task in tasks:
        task.cancel()
    logger.info(f"Cancelling {len(tasks)} outstanding tasks")
    await asyncio.gather(*tasks, return_exceptions=True)
    
    loop = asyncio.get_event_loop()
    loop.stop()

@app.before_serving
async def startup():
    await key_manager.initialize()
    logger.info(f"Server starting with model: {CURRENT_MODEL}")
    logger.info("Press Alt+1 for meta-llama/llama-4-maverick:free")
    logger.info("Press Alt+2 for google/gemini-2.0-flash-thinking-exp:free")
    logger.info("Press Alt+3 for google/gemini-2.0-flash-lite-preview-02-05:free")
    logger.info("Press Alt+4 for google/gemini-2.0-pro-exp-02-05:free")
    logger.info("Press Alt+4 for google/gemini-2.0-pro-exp-02-05:free")
    logger.info("Press Alt+5 for google/gemma-3-27b-it:free")    
    logger.info("Press Alt+6 for google/gemini-2.5-pro-exp-03-25:free")  

@app.after_serving
async def shutdown():
    await cleanup()

@app.route('/v1/chat/completions', methods=['POST'])
async def chat_completion():
    start_time = time.time()
    request_id = f"req_{int(start_time * 1000)}"
    
    try:
        data = await request.get_json()
        
        if not data.get("messages"):
            return {"error": "messages field is required"}, 400

        payload = {
            "model": data.get('model', CURRENT_MODEL),
            "messages": data["messages"],
            "stream": data.get('stream', True),
            "temperature": data.get('temperature', 0.7),
            "max_tokens": data.get('max_tokens'),
        }

        cache_key = get_cache_key(payload)
        
        if not payload["stream"]:
            cached_response = response_cache.get(cache_key)
            if cached_response:
                return cached_response

        current_api_key = key_manager.get_next_key()
        max_retries = min(3, len(API_KEYS))
        retry_count = 0
        
        while retry_count < max_retries:
            session = await key_manager.get_session(current_api_key)

            if payload["stream"]:
                async def generate():
                    async with session.post(
                        "https://openrouter.ai/api/v1/chat/completions",
                        json=payload,
                        headers={
                            "HTTP-Referer": "http://localhost:5000",
                            "X-Title": "Local Development"
                        }
                    ) as response:
                        if response.status != 200:
                            error_msg = await response.text()
                            logger.error(f"[{request_id}] API Error: {error_msg}")
                            yield f"data: {{\"error\": \"{error_msg}\"}}\n\n"
                            return

                        buffer = bytearray()
                        async for chunk in response.content.iter_chunked(1024):
                            buffer.extend(chunk)
                            while b'\n' in buffer:
                                idx = buffer.find(b'\n')
                                line = buffer[:idx].decode('utf-8', errors='ignore')
                                del buffer[:idx + 1]
                                
                                if line:
                                    formatted_data = await format_stream_data(line)
                                    if formatted_data:
                                        yield formatted_data

                        if buffer:
                            line = buffer.decode('utf-8', errors='ignore')
                            formatted_data = await format_stream_data(line)
                            if formatted_data:
                                yield formatted_data

                        yield "data: [DONE]\n\n"

                return Response(generate(), mimetype='text/event-stream')
            else:
                try:
                    async with session.post(
                        "https://openrouter.ai/api/v1/chat/completions",
                        json=payload,
                        headers={
                            "HTTP-Referer": "http://localhost:5000",
                            "X-Title": "Local Development"
                        }
                    ) as response:
                        if response.status != 200:
                            error_msg = await response.text()
                            logger.error(f"[{request_id}] API Error: {error_msg}")
                            current_api_key = key_manager.get_next_key()
                            retry_count += 1
                            continue

                        result = await response.json(loads=ujson.loads)
                        response_cache[cache_key] = result
                        return result
                        
                except Exception as e:
                    logger.error(f"Request failed: {str(e)}")
                    current_api_key = key_manager.get_next_key()
                    retry_count += 1
                    continue

            retry_count += 1
            current_api_key = key_manager.get_next_key()

        return {"error": "All API keys failed"}, 500

    except Exception as e:
        logger.error(f"[{request_id}] Error: {str(e)}")
        return {"error": str(e)}, 500
    
    finally:
        process_time = time.time() - start_time
        if process_time > 1:
            logger.info(f"[{request_id}] Process completed - Duration: {process_time:.3f}s")

@app.route('/metrics', methods=['GET'])
async def metrics():
    return {
        'cache_size': len(response_cache),
        'cache_info': {
            'hits': response_cache.currsize,
            'maxsize': response_cache.maxsize
        },
        'api_keys': {
            'total': len(API_KEYS),
            'request_counts': key_manager.request_counts
        },
        'current_model': CURRENT_MODEL
    }

@app.route('/debug/toggle', methods=['POST'])
async def toggle_debug():
    global DEBUG_MODE
    data = await request.get_json()
    DEBUG_MODE = data.get('enabled', False)
    logging.getLogger().setLevel(logging.DEBUG if DEBUG_MODE else logging.INFO)
    return {"debug_mode": DEBUG_MODE}

@app.route('/debug/status', methods=['GET'])
async def debug_status():
    return {"debug_mode": DEBUG_MODE}

@app.route('/model/set', methods=['POST'])
async def set_model():
    global CURRENT_MODEL
    data = await request.get_json()
    CURRENT_MODEL = data.get('model', CURRENT_MODEL)
    return {"current_model": CURRENT_MODEL}

@app.route('/model/current', methods=['GET'])
async def get_current_model():
    return {"current_model": CURRENT_MODEL}

@app.route('/v1/models', methods=['GET'])
async def list_models():
    return {
        "data": [
            {
                "id": CURRENT_MODEL,
                "object": "model",
                "owned_by": CURRENT_MODEL.split("/")[0] if "/" in CURRENT_MODEL else "unknown",
                "permission": []
            }
        ]
    }

if __name__ == '__main__':
    config = Config()
    config.bind = ["0.0.0.0:5000"]
    config.use_reloader = False
    
    logger.info(f"Starting optimized server with {len(API_KEYS)} API keys")
    logger.info(f"Initial model: {CURRENT_MODEL}")
    logger.info("Press Ctrl+C to shutdown gracefully")
    
    try:
        asyncio.run(serve(app, config))
    except KeyboardInterrupt:
        logger.info("Received keyboard interrupt. Starting graceful shutdown...")
        loop = asyncio.get_event_loop()
        loop.run_until_complete(cleanup())
    finally:
        logger.info("Server shutdown completed.")
