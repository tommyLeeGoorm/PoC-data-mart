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

## Postgres 역할 분리 (mart_reader / mart_writer)

설계 문서에 따라 로컬 Docker 환경의 인증은 Keycloak 대신 Postgres 사용자
분리(`mart_reader` / `mart_writer`)를 사용한다. 마이그레이션
`0002_role_separation`이 두 역할을 생성한다: `mart_reader`는 `mart` 스키마에
대한 `USAGE` + 전 테이블 `SELECT` 권한을, `mart_writer`는 `staging`/`mart`
스키마에 대한 `USAGE` + 전 테이블 `SELECT, INSERT, UPDATE` 권한을 가진다.

현재 extract/transform/query 스크립트는 여전히 `poc` 슈퍼유저로 접속한다 —
이번 변경은 스키마 위에 역할 권한 체계를 갖추는 것이며, 실제 커넥션 문자열을
역할별로 나누는 작업(Makefile에서 다중 DSN을 넘기는 구조 변경 필요)은 범위
밖이다. 두 역할은 향후 스크립트가 최소 권한 원칙으로 접속하도록 전환할 때
사용할 후속 과제로 남겨둔다.
