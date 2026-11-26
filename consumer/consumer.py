
import json
import os
import time
import logging

import psycopg
from kafka import KafkaConsumer, TopicPartition


# 로그 설정
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(message)s'
)
logger = logging.getLogger('notion-consumer')


# PostgreSQL 컬럼 (기존 12개 유지)
COLUMNS = (
    'page_id',
    'issue_title',
    'status',
    'work_type',
    'requester',
    'collaborators',
    'assignee',
    'request_date',
    'end_date',
    'customer',
    'created_time',
    'last_edited_time',
)


# PostgreSQL INSERT / UPDATE
SQL = '''
INSERT INTO public.notion_issues (
    page_id,
    issue_title,
    status,
    work_type,
    requester,
    collaborators,
    assignee,
    request_date,
    end_date,
    customer,
    created_time,
    last_edited_time
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (page_id) DO UPDATE SET
    issue_title = EXCLUDED.issue_title,
    status = EXCLUDED.status,
    work_type = EXCLUDED.work_type,
    requester = EXCLUDED.requester,
    collaborators = EXCLUDED.collaborators,
    assignee = EXCLUDED.assignee,
    request_date = EXCLUDED.request_date,
    end_date = EXCLUDED.end_date,
    customer = EXCLUDED.customer,
    created_time = EXCLUDED.created_time,
    last_edited_time = EXCLUDED.last_edited_time
WHERE public.notion_issues.last_edited_time IS NULL
   OR EXCLUDED.last_edited_time >= public.notion_issues.last_edited_time
'''


# Notion title / rich_text 변환
def get_text(items):
    return ''.join(
        item.get('plain_text', '')
        for item in (items or [])
    )


# Notion JSON -> PostgreSQL 컬럼 변환

import re
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))

def notion_datetime(value):
    if not value:
        return None

    pattern = (
        r'^(\d{4})년\s+(\d{1,2})월\s+(\d{1,2})일\s+'
        r'(오전|오후)\s+(\d{1,2}):(\d{2})$'
    )

    match = re.fullmatch(pattern, value.strip())
    if not match:
        raise ValueError(f'날짜 형식 오류: {value}')

    year, month, day, ampm, hour, minute = match.groups()
    hour = int(hour)

    if ampm == '오전':
        hour = 0 if hour == 12 else hour
    else:
        hour = 12 if hour == 12 else hour + 12

    return datetime(
        int(year), int(month), int(day),
        hour, int(minute), tzinfo=KST
    )


def transform(page):
    props = page.get('properties', {})

    def prop(name):
        return props.get(name, {})

    # select -> 이름
    def select(name):
        value = prop(name).get('select')
        return value.get('name') if value else None

    # date -> YYYY-MM-DD
    def date_value(name):
        value = prop(name).get('date')
        return value.get('start', '')[:10] if value else None

    # rich_text -> 문자열
    def rich_text(name):
        return get_text(
            prop(name).get('rich_text', [])
        )

    # multi_select -> 문자열
    def multi_select(name):
        items = prop(name).get('multi_select', [])
        return ','.join(
            item.get('name', '')
            for item in items
            if item.get('name')
        )

    # 새 Notion DB 속성 검증
    expected_types = {
        '이슈명': 'title',
        '상태': 'select',
        '작업구분': 'rich_text',
        '요청자': 'rich_text',
        '협업자': 'multi_select',
        '담당자': 'select',
        '요청일자': 'date',
        '종료일자': 'date',
        '고객사': 'rich_text',
    }

    for name, expected_type in expected_types.items():
        actual_type = prop(name).get('type')

        if actual_type != expected_type:
            raise ValueError(
                f'Notion 속성 확인 필요: '
                f'{name}, 예상={expected_type}, 실제={actual_type}'
            )

    return {
        'page_id': page['id'],

        'issue_title': get_text(
            prop('이슈명').get('title')
        ),

        'status': select('상태'),

        'work_type': rich_text('작업구분'),

        'requester': rich_text('요청자'),

        'collaborators': multi_select('협업자'),

        'assignee': select('담당자'),

        'request_date': date_value('요청일자'),

        'end_date': date_value('종료일자'),

        'customer': rich_text('고객사'),

        'created_time': notion_datetime(
            (prop('작성일시').get('select') or {}).get('name')
        ),

        'last_edited_time': notion_datetime(
            (prop('최종편집일시').get('select') or {}).get('name')
        ),
    }


# PostgreSQL 연결
def db_connection():
    return psycopg.connect(
        host=os.environ['POSTGRES_HOST'],
        dbname=os.environ['POSTGRES_DB'],
        user=os.environ['POSTGRES_USER'],
        password=os.environ['POSTGRES_PASSWORD'],
        connect_timeout=10,
    )


# Kafka Consumer
def main():
    
    consumer = KafkaConsumer(
        'notion-data-pull',
        bootstrap_servers=['kafka:9092'],
        group_id='notion-postgres-consumer-v2',
        auto_offset_reset='earliest',
        enable_auto_commit=False,
        value_deserializer=lambda value: json.loads(
            value.decode('utf-8')
        ),
    )

    logger.info('Kafka Consumer 연결 완료')

    try:
        for message in consumer:
            try:
                page = message.value
                action = page.get('_sync_action')

                with db_connection() as connection:
                    with connection.cursor() as cursor:

                        # DELETE
                        if action == 'delete':
                            page_id = page['page_id']

                            cursor.execute(
                                'DELETE FROM public.notion_issues '
                                'WHERE page_id = %s',
                                (page_id,)
                            )

                            affected = cursor.rowcount

                        # INSERT / UPDATE
                        elif action is None:

                            record = transform(page)

                            values = tuple(
                                record[name]
                                for name in COLUMNS
                            )

                            cursor.execute(SQL, values)

                        else:
                            raise ValueError(
                                f'Unknown sync action: {action}'
                            )

                # DB 트랜잭션 성공 후 Offset 커밋
                consumer.commit()

                if action == 'delete':
                    logger.info(
                        'DB 삭제 처리 완료: '
                        'page_id=%s deleted_rows=%s offset=%s',
                        page_id,
                        affected,
                        message.offset
                    )

                elif message.offset % 100 == 0:
                    logger.info(
                        'DB 저장 완료: offset=%s page_id=%s',
                        message.offset,
                        record['page_id']
                    )

            except Exception:
                logger.exception(
                    'DB 저장 실패: offset=%s, 재시도 예정',
                    message.offset
                )

                consumer.seek(
                    TopicPartition(
                        message.topic,
                        message.partition
                    ),
                    message.offset
                )

                time.sleep(5)

    finally:
        consumer.close()


if __name__ == '__main__':
    main()
