# 구름EDU 데이터 마트 POC

## 빠른 시작

```bash
cp .env.example .env
uv sync
make up            # mongo + postgres 컨테이너 기동 (몇 초 대기 필요)
make migrate        # 스키마 생성
make seed           # mock 데이터 주입
make extract         # mongo → staging
make transform       # staging → mart
make query USER_ID=u1  # 개인 조회
make test            # 전체 스모크 테스트
make down            # 컨테이너 정리
```

## 설계 문서

- 설계안: `docs/superpowers/specs/2026-07-30-poc-data-mart-design.md`
- 구현 계획: `docs/superpowers/plans/2026-07-30-poc-data-mart.md`

## 스코프

이번 POC는 개인 조회(user_id 기준 구매/수강 이력)만 검증한다. 집계 조회, CDC,
Keycloak 인증, dbt 전환은 다음 단계 과제다 — 자세한 내용은 설계 문서의
"스코프 아웃" 섹션 참고.
