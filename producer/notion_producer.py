import os
import json
import logging

import requests
from fastapi import FastAPI, Request, HTTPException
from kafka import KafkaProducer

app = FastAPI()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger('notion-producer')

# 동기화할 Notion 데이터 소스와 API 버전은 환경변수로 변경 가능
NOTION_DATA_SOURCE_ID = os.environ['NOTION_DATA_SOURCE_ID']
NOTION_VERSION = os.getenv('NOTION_API_VERSION', '2025-09-03')
KAFKA_TOPIC = 'notion-data-pull'


def notion_headers():
    # Notion API 호출에 필요한 인증 토큰과 공통 헤더 구성
    token = os.getenv('NOTION_TOKEN')
    if not token:
        raise HTTPException(500, 'NOTION_TOKEN is not configured')
    return {'Authorization': f'Bearer {token}', 'Notion-Version': NOTION_VERSION, 'Content-Type': 'application/json'}


def publish(key, value):
    # 페이지 ID를 메시지 키로 사용함
    producer = KafkaProducer(
        bootstrap_servers=['kafka:9092'],
        key_serializer=lambda item: item.encode('utf-8'),
        value_serializer=lambda item: json.dumps(item, ensure_ascii=False).encode('utf-8'),
        acks='all', retries=3,
    )
    try:
        # 비동기 전송 결과를 기다려 Kafka 저장 성공 여부 확인
        producer.send(KAFKA_TOPIC, key=key, value=value).get(timeout=30)
    finally:
        producer.close(timeout=10)


@app.get('/check')
def check():
    # 서버 응답 여부만 확인하는 상태 점검 logging
    return {'status': 'ok'}


@app.post('/webhook')
async def webhook(request: Request):
    raw = await request.body()
    if len(raw) > 1048576:
        raise HTTPException(413, 'Payload too large')
    try:
        event = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        raise HTTPException(400, 'Invalid JSON')
    if not isinstance(event, dict):
        raise HTTPException(400, 'Expected JSON object')
    if 'verification_token' in event:
        # 웹훅 등록 확인 요청은 데이터 동기화 없이 응답
        return {'received': True, 'verification': True}

    event_type = event.get('type', '')
    entity = event.get('entity') or {}
    page_id = entity.get('id')
    if entity.get('type') != 'page' or not page_id:
        return {'received': True, 'ignored': 'not_page'}

    # Consumer에서 notion_issues에 저장된 페이지 ID만 삭제하도록 처리
    if event_type in ('page.deleted', 'page.archived'):
        publish(page_id, {'_sync_action': 'delete', 'page_id': page_id, 'event_type': event_type})
        logger.info('NOTION PAGE DELETE PUBLISHED: %s %s', event_type, page_id)
        return {'received': True, 'action': 'delete_published'}

    # 생성·수정·복원 이벤트만 최신 페이지 조회 대상으로 처리
    allowed = {'page.created', 'page.properties_updated', 'page.content_updated', 'page.undeleted', 'page.unarchived'}
    if event_type not in allowed:
        return {'received': True, 'ignored': 'event_type'}

    # 이벤트의 페이지 ID로 최신 데이터를 가져온 뒤 동기화 대상인지 확인
    response = requests.get(f'https://api.notion.com/v1/pages/{page_id}', headers=notion_headers(), timeout=20)
    response.raise_for_status()
    page = response.json()
    parent = page.get('parent') or {}
    if parent.get('type') != 'data_source_id' or parent.get('data_source_id') != NOTION_DATA_SOURCE_ID:
        return {'received': True, 'ignored': 'other_data_source'}

    if page.get('archived') or page.get('in_trash'):
        # 조회 시점에 보관·휴지통 상태라면 삭제 메시지로 전송
        publish(page_id, {'_sync_action': 'delete', 'page_id': page_id, 'event_type': event_type})
        logger.info('NOTION PAGE DELETE PUBLISHED: archived/in_trash %s', page_id)
        return {'received': True, 'action': 'delete_published'}

    # 정상 페이지는 원본 JSON을 Kafka로 전달
    publish(page_id, page)
    logger.info('NOTION PAGE PUBLISHED: %s %s', event_type, page_id)
    return {'received': True, 'action': 'published'}


@app.get('/notion/data')
def get_notion_data():
    # 데이터 소스의 페이지를 최대 100개씩 조회해 전체 결과 수집
    url = f'https://api.notion.com/v1/data_sources/{NOTION_DATA_SOURCE_ID}/query'
    results = []
    cursor = None
    while True:
        payload = {'page_size': 100}
        if cursor:
            payload['start_cursor'] = cursor
        response = requests.post(url, headers=notion_headers(), json=payload, timeout=30)
        response.raise_for_status()
        data = response.json()
        results.extend(data.get('results', []))
        if not data.get('has_more'):
            break
        # 다음 조회 위치를 이어받아 나머지 페이지 조회
        cursor = data.get('next_cursor')
        if not cursor:
            raise HTTPException(502, 'Notion pagination cursor missing')
    return {'count': len(results), 'results': results}


@app.post('/notion/publish')
def publish_notion_data():
    # 전체 페이지를 조회해 일괄 전송하는 수동 동기화 API
    pages = get_notion_data()['results']
    producer = KafkaProducer(
        bootstrap_servers=['kafka:9092'],
        key_serializer=lambda item: item.encode('utf-8'),
        value_serializer=lambda item: json.dumps(item, ensure_ascii=False).encode('utf-8'),
        acks='all', retries=3,
    )
    try:
        # 하나의 Producer로 모두 전송한 뒤 각 메시지의 저장 결과 확인
        futures = [producer.send(KAFKA_TOPIC, key=page['id'], value=page) for page in pages]
        for future in futures:
            future.get(timeout=30)
    finally:
        producer.close(timeout=10)
    return {'status': 'success', 'topic': KAFKA_TOPIC, 'published': len(pages)}


if __name__ == '__main__':
    # 파일을 직접 실행하면 8000번 포트로 API 서버 시작
    import uvicorn
    uvicorn.run(app, host='0.0.0.0', port=8000)
