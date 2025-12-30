import argparse
import asyncio
import json
import logging
import os
import sys
import time
import uuid
from typing import Dict

import websockets

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from protocols import (
    EventType,
    MsgType,
    finish_connection,
    finish_session,
    receive_message,
    start_connection,
    start_session,
    wait_for_event,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("PodcastTTS")

ENDPOINT = "wss://voice.ap-southeast-1.bytepluses.com/api/v3/sami/podcasttts"


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--appid", required=True, default="", help="APP ID")
    parser.add_argument("--access_token", required=True, default="", help="Access Key")
    parser.add_argument("--text", required=True, default="", help="Input text")
    parser.add_argument("--resource-id", default="volc.service_type.10050", help="Audio Resource ID")
    parser.add_argument("--encoding", default="mp3", choices=["mp3", "wav"], help="Audio format")
    parser.add_argument("--input-id", default="test_podcast", help="Unique input identifier")
    parser.add_argument("--scene", default="deep_research", choices=["deep_research", "news"], help="Usage scenario")
    parser.add_argument("--use-head-music", default=True, action="store_true", help="Enable background music")
    parser.add_argument("--endpoint", default=ENDPOINT, help="WebSocket endpoint URL")

    args = parser.parse_args()

    if args.appid == "" or args.access_token == "" or args.text == "":
        logger.error("APP ID or Access Key or Text is required")
        return
    headers = {
        "X-Api-App-Id": args.appid,
        "X-Api-App-Key": "aGjiRDfUWi",
        "X-Api-Access-Key": args.access_token,
        "X-Api-Resource-Id": args.resource_id,
        "X-Api-Connect-Id": str(uuid.uuid4()),
    }

    params = {
        "text": args.text,
        "encoding": args.encoding,
        "input_id": args.input_id,
        "scene": args.scene,
        "use_head_music": args.use_head_music
    }


    is_podcast_round_end = False  # 标志当前轮是否结束
    audio_received = False  # 标志是否收到音频数据
    last_round_id = -1  # 上一轮的轮次ID
    task_id = ""  # 任务ID
    websocket = None  # websocket连接
    retry_num = 5  # 重试次数
    podcast_audio = bytearray()  # 整个播客的音频数据
    audio = bytearray()  # 当前轮的音频数据
    voice = ""  # 当前轮的说话人
    current_round = 0  # 当前轮次ID
    try:
        # 建立WebSocket连接	client<----------->server
        websocket = await websockets.connect(
            ENDPOINT,
            additional_headers=headers
        )
        while retry_num > 0:
            req_params = {
                "input_id": params["input_id"],
                "input_text": params["text"],
                "action": 0,
                "scene": params["scene"],
                "use_head_music": params["use_head_music"],
                "audio_config": {
                    "format": params["encoding"],
                    "sample_rate": 24000,
                    "speech_rate": 0
                }
            }
            if not is_podcast_round_end:
                req_params["retry_info"] = {
                    "retry_task_id": task_id,
                    "last_finished_round_id": last_round_id
                }
            # Start connection [event=1] -----------> server
            await start_connection(websocket)
            # Connection started [event=50] <---------- server
            await wait_for_event(
                websocket,
                MsgType.FullServerResponse,
                EventType.ConnectionStarted
            )
            session_id = str(uuid.uuid4())
            if not task_id:
                task_id = session_id
            # Start session [event=100] -----------> server
            await start_session(
                websocket,
                json.dumps(req_params).encode(),
                session_id
            )
            # Session started [event=150] <---------- server
            await wait_for_event(
                websocket,
                MsgType.FullServerResponse,
                EventType.SessionStarted
            )
            # Finish session [event=102] -----------> server
            await finish_session(websocket, session_id)
            while True:
                # 接收响应内容
                msg = await receive_message(websocket)
                # 音频数据块

                if msg.type == MsgType.AudioOnlyServer and msg.event == EventType.PodcastRoundResponse:
                    if not audio_received and audio:
                        audio_received = True
                    audio.extend(msg.payload)
                    logger.info(f"Audio received: {len(msg.payload)}")
                # 错误信息
                elif msg.type == MsgType.Error:
                    raise RuntimeError(f"Server error: {msg.payload.decode()}")
                elif msg.type == MsgType.FullServerResponse:
                    # 播客开始
                    if msg.event == EventType.PodcastRoundStart:
                        data = json.loads(msg.payload.decode().encode("utf-8"))
                        voice = data.get("speaker")
                        current_round = data.get("round_id")
                        if current_round == -1:
                            voice = "head_music"
                        is_podcast_round_end = False
                        logger.info(f"New round started: {data}")
                    # 播客结束
                    if msg.event == EventType.PodcastRoundEnd:
                        is_podcast_round_end = True
                        last_round_id = current_round
                        if audio:
                            filename = f"{voice}_{current_round}.{params["encoding"]}"
                            with open(filename, "wb") as f:
                                f.write(audio)
                            podcast_audio.extend(audio)
                            logger.info(f"Saved partial audio: {filename}")
                            audio.clear()
                        continue
                # 会话结束
                if msg.event == EventType.SessionFinished:
                    break
            if not audio_received:
                raise RuntimeError("No audio data received")
            # 保持连接，方便下次请求
            await finish_connection(websocket)
            await wait_for_event(
                websocket,
                MsgType.FullServerResponse,
                EventType.ConnectionFinished
            )
            # 播客结束, 保存最终音频文件
            if is_podcast_round_end and podcast_audio:
                filename = f"podcast_final.{params["encoding"]}"
                with open(filename, "wb") as f:
                    f.write(podcast_audio)
                logger.info(f"Final audio saved: {filename}")
                break
            else:
                logger.error(f"Current podcast not finished, resuming from round {last_round_id}")
                retry_num -= 1
                await asyncio.sleep(1)
    finally:
        if websocket:
            await websocket.close()


if __name__ == "__main__":
    asyncio.run(main())
