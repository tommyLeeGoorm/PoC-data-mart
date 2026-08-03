# mart/ — Alembic 스키마 마이그레이션

이 디렉터리는 Postgres의 `staging`/`mart` 스키마를 [Alembic](https://alembic.sqlalchemy.org/)으로 버전 관리한다.

## Alembic이 뭔가

SQLAlchemy 생태계의 DB 스키마 마이그레이션 도구. DB 스키마 변경(테이블 생성, 컬럼 추가, 권한 설정 등)을 git 커밋처럼 순서가 있는 파일(`versions/*.py`)로 관리해서:

- 지금 DB가 어느 버전 상태인지 코드로 추적 가능
- 여러 개발자/환경이 항상 같은 절차로 같은 스키마에 도달
- 잘못된 변경을 `downgrade()`로 되돌릴 수 있음

을 보장한다.

## 파일 구성

```
mart/
├── alembic.ini       # Alembic 설정 (스크립트 위치, 로깅 설정 등)
├── alembic/
│   ├── env.py         # 실행 시 DB 접속 설정을 담당하는 부트스트랩 스크립트
│   └── versions/
│       ├── 0001_initial_schema.py    # staging/mart 스키마 + 5개 테이블 생성
│       └── 0002_role_separation.py   # mart_reader/mart_writer role 생성 + 권한 부여
```

### `alembic.ini`

Alembic의 정적 설정 파일. `script_location`(마이그레이션 파일 위치), 로깅 포맷 등을 정의한다. `sqlalchemy.url`은 의도적으로 비워뒀다 — DB 접속 문자열(비밀번호 포함)을 여기 하드코딩하면 그대로 git에 노출되므로, 실제 값은 `env.py`가 런타임에 `.env`의 `POSTGRES_DSN`을 읽어서 주입한다.

### `alembic/env.py`

`alembic upgrade head` 같은 명령을 실행하면 Alembic이 마이그레이션 파일을 실행하기 전에 항상 먼저 이 스크립트를 실행한다. 하는 일:

1. `.env`를 로드해서 `POSTGRES_DSN`을 읽는다. (이 프로젝트의 다른 스크립트들 — `extract/db.py` 등 — 과 달리 Alembic은 독립 프로세스로 실행되므로 여기서 별도로 `load_dotenv()`를 호출해야 한다)
2. `config.set_main_option("sqlalchemy.url", ...)`로 `alembic.ini`의 빈 `sqlalchemy.url`에 실제 접속 문자열을 채운다.
3. `target_metadata = None` — 이 프로젝트는 SQLAlchemy ORM 모델을 쓰지 않고 마이그레이션을 `op.create_table(...)`로 직접 작성하므로, autogenerate(ORM 모델과 DB를 비교해 마이그레이션을 자동 생성하는 기능) 대상이 없다.
4. `run_migrations_online()` / `run_migrations_offline()` 중 하나를 실행한다. 이 프로젝트는 항상 online 모드(DB에 실제로 연결해서 SQL을 바로 실행)만 쓴다. offline 모드는 DB에 연결하지 않고 실행될 SQL을 텍스트로만 출력하는 모드로(`alembic upgrade head --sql`), DBA에게 스크립트를 넘겨 수동 검토시키고 싶을 때 쓰는 표준 Alembic 템플릿이며 이 POC에서는 사용하지 않는다.
5. `poolclass=pool.NullPool` — 마이그레이션은 한 번 연결해서 DDL 몇 개 실행하고 끝나는 단발성 작업이라 커넥션 풀이 불필요하고, 오히려 풀에 연결이 남아 프로세스 종료를 막는 상황을 피하기 위해 매번 새 연결을 만들고 바로 끊는 `NullPool`을 쓴다.

### `alembic/versions/0001_initial_schema.py` — 테이블 생성

`staging`/`mart` 스키마(네임스페이스)와 5개 테이블을 만든다:

| 테이블 | 스키마 | 역할 |
|---|---|---|
| `raw_pay_logs` | staging | Mongo `pay_logs`를 그대로 옮겨온 결제 원본 |
| `raw_products` | staging | Mongo `products`를 정규화해서 옮겨온 상품 원본 |
| `fact_purchase` | mart | 정제된 구매 fact 테이블 (freshness-guard UPSERT 대상) |
| `dim_product` | mart | 정제된 상품 dimension 테이블 |
| `pipeline_state` | mart | 컬렉션별 incremental extract watermark 저장 |

### `alembic/versions/0002_role_separation.py` — 권한 분리

테이블 구조는 건드리지 않고 Postgres role만 추가한다:

- `mart_reader` — `mart` 스키마 **읽기 전용** (조회 API용)
- `mart_writer` — `staging`+`mart` **읽기/쓰기** (extract/transform 파이프라인용)

`ALTER DEFAULT PRIVILEGES`를 함께 실행해서, 이후 새 마이그레이션이 추가하는 테이블에도 자동으로 같은 권한이 적용되도록 예약해둔다 (이게 없으면 0002 시점에 존재하는 테이블에만 권한이 붙고, 나중에 추가되는 테이블은 매번 권한을 수동으로 다시 부여해야 한다).

두 관심사(테이블 구조 vs 권한)를 별도 파일로 분리한 이유는 독립적으로 롤백/리뷰할 수 있게 하기 위해서다 — `revision`/`down_revision`으로 체인이 이어지므로 실행 순서는 항상 보장된다.

## 마이그레이션 추가하는 법

스키마를 바꿀 때는 **기존 파일을 수정하지 않고** 새 버전 파일을 추가한다 (이미 적용된 마이그레이션은 배포 이력이므로 건드리지 않는 게 원칙).

```python
# mart/alembic/versions/0003_<설명>.py
from alembic import op
import sqlalchemy as sa

revision = "0003"
down_revision = "0002"   # 현재 head를 가리켜야 함
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "dim_user",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("email_hash", sa.Text),
        schema="mart",
    )


def downgrade() -> None:
    op.drop_table("dim_user", schema="mart")
```

파일명 자체(`0003_...`)는 Alembic이 신경 쓰지 않는다 — 실제 순서를 결정하는 건 파일 안의 `revision`/`down_revision` 문자열이다. 숫자 접두사는 사람이 보기 편하라고 붙이는 관례일 뿐이다.

## 실행

```bash
uv run alembic -c mart/alembic.ini upgrade head    # 최신 버전까지 적용
uv run alembic -c mart/alembic.ini downgrade -1    # 한 단계 롤백
```

Alembic은 DB 안에 `alembic_version` 테이블을 만들어 "지금 어느 revision까지 적용됐는지"를 추적한다. 이미 적용된 revision은 다시 실행하지 않으므로 `upgrade head`를 여러 번 실행해도 안전하다.
