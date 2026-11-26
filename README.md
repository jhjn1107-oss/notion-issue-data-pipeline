# Notion Issue Data Pipeline

## Project Overview

Notion의 이슈 데이터를 실시간에 가깝게 수집하고,
Kafka를 통해 전달하여 PostgreSQL에 저장한 후
MicroStrategy 대시보드에서 시각화하는 데이터 파이프라인입니다.

## Architecture

```mermaid
flowchart LR
    A[Notion API / Webhook] --> B[FastAPI Producer]
    B --> C[Apache Kafka]
    C --> D[Python Consumer]
    D --> E[PostgreSQL]
    E --> F[MicroStrategy]
```

## Tech Stack

| Category | Technology |
|---|---|
| OS | Rocky Linux 9.3 |
| Container Orchestration | Kubernetes |
| Container Runtime | containerd |
| Network | Calico |
| API | FastAPI |
| Language | Python |
| Message Broker | Apache Kafka |
| Database | PostgreSQL |
| Visualization | MicroStrategy |

## Key Features

- Notion API를 활용한 초기 데이터 수집
- Webhook 기반 변경 이벤트 수집
- Kafka 기반 비동기 메시지 처리
- PostgreSQL 데이터 등록, 수정 및 삭제
- Page ID 기반 중복 데이터 방지
- Kubernetes 기반 애플리케이션 배포 및 관리
- Kafka UI 기반 메시지 모니터링
- MicroStrategy 기반 이슈 데이터 시각화

## Project Structure

| Directory | Description |
|---|---|
| producer | Notion 데이터 수집 및 Kafka 메시지 발행 |
| consumer | Kafka 메시지 처리 및 PostgreSQL 적재 |
| kubernetes | Kubernetes 배포 및 서비스 설정 |
| tests | 데이터 정합성 검증 코드 |

## Network Configuration

| Component | Service Type | Port | NodePort |
|---|---|---|---|
| Producer | NodePort | 8000 | 35000 |
| Kafka | ClusterIP | 9092 | - |
| Kafka UI | NodePort | 8080 | 30080 |
| Consumer | None | - | - |
| PostgreSQL | NodePort | 5432 | 31107 |

## Security

API Token 및 데이터베이스 비밀번호는
환경변수와 Kubernetes Secret을 통해 관리합니다.

실제 인증 정보 및 운영 환경의 식별 정보는
저장소에 포함하지 않는 것을 원칙으로 합니다.

## Deployment

배포 전 Kubernetes Secret, 환경변수, 이미지 및
스토리지 설정을 사용자 환경에 맞게 구성해야 합니다.

