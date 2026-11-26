import re
#!/usr/bin/env python3
"""Read-only Notion ↔ PostgreSQL full-column reconciliation via existing K8s pods."""
import json
import subprocess
import sys
from collections import Counter
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))

NAMESPACE = 'default'
SOURCE_DEPLOYMENT = 'deployment/producer-notion-kafka'
DB_DEPLOYMENT = 'deployment/postgres'
DATABASE = 'notion_db'
TABLE = 'public.notion_issues'
COLUMNS = ('page_id', 'issue_title', 'status', 'work_type', 'requester',
           'collaborators', 'assignee', 'request_date', 'end_date', 'customer',
           'created_time', 'last_edited_time')

# This runs INSIDE the existing FastAPI container, reusing its Notion credentials.
NOTION_FETCH = r'''
import json, os, sys, requests
source_id = os.environ.get('NOTION_DATA_SOURCE_ID')
token = next((os.environ.get(k) for k in ('NOTION_TOKEN','NOTION_API_KEY','NOTION_SECRET','NOTION_INTEGRATION_TOKEN') if os.environ.get(k)), None)
if not source_id or not token:
    sys.exit('ERROR: FastAPI container must expose NOTION_DATA_SOURCE_ID and a Notion token env var.')
headers={'Authorization':'Bearer '+token,'Notion-Version':'2025-09-03','Content-Type':'application/json'}
url=f'https://api.notion.com/v1/data_sources/{source_id}/query'
all_pages=[]; cursor=None
while True:
    body={'page_size':100}
    if cursor: body['start_cursor']=cursor
    response=requests.post(url,headers=headers,json=body,timeout=45)
    response.raise_for_status()
    data=response.json()
    all_pages.extend(data.get('results',[]))
    if not data.get('has_more'): break
    cursor=data.get('next_cursor')
    if not cursor: raise RuntimeError('has_more=true but no next_cursor')
print(json.dumps({'source_id':source_id,'pages':all_pages},ensure_ascii=False))
'''


def run(args):
    p = subprocess.run(args, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if p.returncode:
        raise RuntimeError(f"Command failed: {' '.join(args[:5])}\n{p.stderr.strip() or p.stdout.strip()}")
    return p.stdout


def rich(items):
    return ''.join(x.get('plain_text', x.get('text',{}).get('content','')) for x in (items or []))


def prop(page, name):
    return (page.get('properties') or {}).get(name) or {}


def select(page, name):
    return (prop(page,name).get('select') or {}).get('name')


def rt(page,name):
    return rich(prop(page,name).get('rich_text'))


def date(page,name):
    return (prop(page,name).get('date') or {}).get('start')


def normalize_timestamp(value):
    if value is None or value == '': return None
    try:
        dt = datetime.fromisoformat(str(value).replace('Z','+00:00'))
        if dt.tzinfo is None: dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat(timespec='microseconds')
    except (ValueError,TypeError):
        return str(value)


def norm(col,value):
    if col in ('created_time','last_edited_time'):
        return normalize_timestamp(value)
    if col in ('request_date','end_date'):
        return str(value)[:10] if value is not None else None
    if value is None or value == '': return None
    return str(value)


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


def notion_row(page):
    multi = prop(page,'협업자').get('multi_select') or []
    return {
        'page_id': page['id'],
        'issue_title': rich(prop(page,'이슈명').get('title')),
        'status': select(page,'상태'),
        'work_type': rt(page,'작업구분'),
        'requester': rt(page,'요청자'),
        'collaborators': ','.join(
    x.get('name', '')
    for x in multi
    if x.get('name')
),
        'assignee': select(page,'담당자'),
        'request_date': date(page,'요청일자'),
        'end_date': date(page,'종료일자'),
        'customer': rt(page,'고객사'),
        'created_time': notion_datetime(
    (prop(page, '작성일시').get('select') or {}).get('name')
),
'last_edited_time': notion_datetime(
    (prop(page, '최종편집일시').get('select') or {}).get('name')
),
    }


def main():
    print('Notion 원본 데이터 조회 중...', flush=True)
    raw = run(['kubectl','-n',NAMESPACE,'exec',SOURCE_DEPLOYMENT,'--','python','-c',NOTION_FETCH])
    notion_data = json.loads(raw)
    pages = [p for p in notion_data['pages'] if not p.get('in_trash') and not p.get('archived')]
    notion = {p['id']: notion_row(p) for p in pages}
    if len(notion) != len(pages):
        raise RuntimeError('Notion에서 중복 page_id가 발견되었습니다.')
    print('PostgreSQL 데이터 조회 중...', flush=True)
    sql = "SELECT COALESCE(json_agg(row_to_json(t)), '[]'::json) FROM (SELECT " + ', '.join(COLUMNS) + f" FROM {TABLE}) t;"
    raw_db = run(['kubectl','-n',NAMESPACE,'exec',DB_DEPLOYMENT,'--','psql','-U','postgres','-d',DATABASE,'-At','-c',sql])
    db_rows = json.loads(raw_db.strip())
    db = {r['page_id']:r for r in db_rows}
    only_notion = sorted(set(notion)-set(db))
    only_db = sorted(set(db)-set(notion))
    mismatches=[]
    field_counts=Counter()
    for pid in sorted(set(notion)&set(db)):
        for col in COLUMNS[1:]:
            a,b=norm(col,notion[pid].get(col)),norm(col,db[pid].get(col))
            if a!=b:
                mismatches.append({'page_id':pid,'column':col,'notion':a,'postgres':b})
                field_counts[col]+=1
    result={'source_id':notion_data['source_id'], 'notion_count':len(notion),
            'postgres_count':len(db), 'missing_in_postgres':only_notion,
            'extra_in_postgres':only_db, 'field_mismatches':mismatches,
            'field_mismatch_counts':dict(field_counts),
            'checked_columns':list(COLUMNS)}
    path='verify_result.json'
    with open(path,'w',encoding='utf-8') as f: json.dump(result,f,ensure_ascii=False,indent=2)
    print(f"\nNotion: {len(notion)}건 | PostgreSQL: {len(db)}건")
    print(f"DB 누락: {len(only_notion)}건 | DB에만 존재: {len(only_db)}건 | 컬럼 불일치: {len(mismatches)}건")
    if field_counts: print('불일치 컬럼:',dict(field_counts))
    for x in mismatches[:10]: print('예시:',x)
    print(f'전체 결과: {path}')
    if only_notion or only_db or mismatches:
        print('결과: 불일치 (원본 조회와 DB 저장 사이에 변경이 있었을 수도 있습니다.)')
        return 1
    print('결과: 일치 (검사 시점의 12개 컬럼 기준)')
    return 0

if __name__=='__main__':
    try: sys.exit(main())
    except (RuntimeError,ValueError,KeyError,json.JSONDecodeError) as e:
        print(f'검사 실패: {e}',file=sys.stderr)
        sys.exit(2)

