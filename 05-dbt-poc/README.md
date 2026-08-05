# 5차 POC: dbt + Astronomer Cosmos on Airflow

`02-airflow-poc`의 raw SQL transform 레이어(`transform/001_fact_purchase.sql` 등)를 **dbt
모델**로 옮기고, **Astronomer Cosmos**로 dbt 프로젝트를 Airflow DAG에 통합하는 POC.

![poc_dbt_pipeline DAG 실행 성공 화면](docs/screenshots/airflow-dag-success.png)

*실제 스케줄러(`airflow dags trigger`)로 `poc_dbt_pipeline`을 돌려서 11개 task 전부 성공한
화면. `dbt_transform` 그룹 안에 `stg_pay_logs`/`stg_products`/`fact_purchase`/`dim_product`가
개별 task로 펼쳐진 게 보인다 — 5-4~5-8에서 고친 버그 5개(YAML 파싱 오류, protobuf 충돌, venv
경합, Dataset 등록 경합 등)를 전부 해결한 뒤의 결과.*

> 코드를 몰라도 이해할 수 있도록 아래 "dbt가 뭔지" 섹션부터 순서대로 읽으면 됩니다.

## 0. dbt가 뭔지 (배경 지식)

`02-airflow-poc`는 SQL 파일(`transform/001_fact_purchase.sql`)을 직접 짜서 순서대로 실행하는
방식이었다. 이 방식의 한계:

- SQL 파일이 몇 개 안 될 땐 괜찮지만, 늘어나면 "이 SQL이 저 SQL보다 먼저 실행돼야 한다"는
  순서를 사람이 계속 관리해야 한다.
- "이 컬럼은 절대 비면 안 된다", "이 값은 중복되면 안 된다" 같은 데이터 검증을 짤 때마다
  SQL/Python 코드를 새로 써야 한다.

**dbt**(data build tool)는 이 두 가지를 도구가 대신하게 만든다:

- SQL 안에 `{{ ref('다른_모델') }}` 라고만 적으면, dbt가 "이 모델은 저 모델에 의존한다"는 걸
  자동으로 파악해서 실행 순서를 알아서 정한다.
- `not_null`(비면 안 됨), `unique`(중복되면 안 됨) 같은 검증을 SQL 코드 없이 YAML 설정
  한 줄로 선언할 수 있다.

**Astronomer Cosmos**는 이 dbt 프로젝트를 Airflow가 이해하게 통역해주는 도구다. dbt 모델
하나하나가 Airflow 화면에서 개별 task로 쪼개져 보여서, "어느 모델에서 실패했는지" 한눈에
보인다 (`BashOperator`로 `dbt run` 전체를 한 덩어리로 돌리면 이게 안 보인다).

## 0-1. `02-airflow-poc`과 정확히 뭐가 다른가 (솔직한 비교)

**먼저 인정할 것**: 이 POC은 모델이 딱 4개(`stg_pay_logs`, `stg_products`, `fact_purchase`,
`dim_product`)뿐이라, "의존성 수백 개를 자동으로 관리해준다"는 dbt의 대표 이점은 이 규모에서는
**증명되지 않는다**. 파일 2개짜리 순서 관리는 `001_`, `002_` 같은 파일명 접두사로도 전혀
불편하지 않다. 모델 구조가 그 이점을 "지원"은 하지만(모델 추가 시 DAG 코드를 안 건드려도 됨),
이 POC 자체가 그걸 실측으로 보여주진 못한다.

**대신 지금 규모에서도 이미 확실히 증명된 차이가 두 가지 있다** — `02-airflow-poc/dags/poc_pipeline.py`
와 `05-dbt-poc/dags/poc_dbt_pipeline.py`를 나란히 비교하면 나온다.

### 차이 1: 부분 재실행이 되느냐, 전체를 다시 돌려야 하느냐

`02-airflow-poc`은 `transform`이라는 **Airflow task 1개**다:

```python
transform = BashOperator(
    task_id="transform",
    bash_command="cd /opt/airflow && python -m transform.run_transform",
)
```

`run_transform.py` 내부는 `sql_dir.glob("*.sql")`로 찾은 파일들을 for문으로 하나씩 실행한다.
즉 SQL 파일이 몇 개든 **Airflow 입장에선 안이 안 보이는 블랙박스 task 1개**다. 이 안에서
파일 하나가 실패하면? Airflow는 "transform task 실패"라고만 알고, **재시도 버튼을 누르면
안에 있던 SQL 전부를 처음부터 다시 실행한다** — 이미 성공했던 것까지 전부.

`05-dbt-poc`은 모델 하나당 Airflow task가 하나씩(`fact_purchase.run`, `dim_product.run` 등)
따로 생긴다. 특정 모델만 실패하면 Airflow 화면에 그 task만 빨갛게 표시되고, **그 task만
따로 재시도**할 수 있다.

모델이 4개일 때는 "그까짓 거 다시 돌리면 되지" 싶지만, 모델이 400개고 하나당 처리 시간이
5분이면 이야기가 달라진다: 399번째에서 실패하면 —
- `02` 방식: 이미 끝난 398개까지 포함해서 **약 33시간**을 다시 기다림
- `05` 방식: 399번째 하나만 재시도, **5분**

### 차이 2: 병렬로 도느냐, 파일명 순서로 강제 직렬 실행되느냐

`stg_pay_logs`와 `stg_products`는 서로 아무 의존관계가 없다 — 동시에 돌아도 전혀 문제없다.
그런데 `02` 방식은 파일명이 `001_`, `002_`라서 **무조건 하나가 끝나야 다음이 시작**한다
(서버 자원이 놀고 있어도). `05`는 Cosmos가 실제 의존관계(`ref()`)를 보고 그래프를 그리기
때문에, 서로 관계없는 모델은 **자동으로 동시에 실행**된다.

그리고 이 "실행 순서 = 파일명 숫자"라는 방식 자체가 사람에게 부담을 지운다: 새 SQL을 추가할
때마다 "내 파일이 몇 번이어야 하지?"를 사람이 직접 판단해야 하고, 실수로 의존하는 테이블보다
빠른 번호를 붙이면 **에러 없이 조용히 옛날 데이터로 계산된다.** dbt는 `ref()`로만 관계를
표현하므로 이 실수 자체가 구조적으로 불가능하다(참조가 안 맞으면 dbt가 즉시 에러를 낸다).

### 결론

"의존성 그래프 자동 관리"는 **규모가 커져야 체감되는 이점**이라 이 4개짜리 POC은 증명하지
못했지만, **"부분 재실행"과 "병렬 실행"은 모델이 2개뿐인 지금도 이미 실제 이득**이다 — 그리고
모델 수가 늘어날수록 이 두 가지 이득도 같이 커진다(재실행 낭비 시간도, 놀고 있는 병렬 자원도
전부 모델 수에 비례해서 커지기 때문).

## 1. 이 POC의 전체 흐름

```mermaid
flowchart LR
    Mongo[("MongoDB<br/>(pay_logs, products)")]
    subgraph Extract["1. Extract (Python)"]
        E1["extract_pay_logs.py"]
        E2["extract_products.py"]
    end
    subgraph Staging["2. Staging (Postgres, Alembic이 스키마 관리)"]
        S1[("staging.raw_pay_logs")]
        S2[("staging.raw_products")]
    end
    subgraph DBT["3. dbt (Cosmos가 Airflow task로 쪼갬)"]
        V1["stg_pay_logs (view)"]
        V2["stg_products (view)"]
        M1["mart.fact_purchase<br/>(incremental)"]
        M2["mart.dim_product<br/>(table, full-refresh)"]
    end

    Mongo --> E1 --> S1
    Mongo --> E2 --> S2
    S1 -->|source| V1 --> |ref| M1
    S2 -->|source| V2 --> |ref| M2

    style DBT fill:#1f2d1f,stroke:#61af6c
```

**소유권**: `staging.*`와 `mart.pipeline_state`(watermark 기록용)는 Alembic이 CREATE한다.
`mart.fact_purchase`/`mart.dim_product`는 dbt가 (매 실행마다) CREATE/갱신한다 — dbt가 이
스키마에 CREATE 권한이 필요하므로, Alembic이 미리 `mart` 스키마 자체는 만들어둔다.

## 2. 로컬 실행 (Airflow 없이 dbt만)

```bash
cp .env.example .env
make up          # mongo:27020, postgres:55435 기동
make migrate      # staging 테이블 + mart 스키마 생성
make seed          # MongoDB에 샘플 데이터 삽입
make extract        # MongoDB → staging.raw_*
make dbt-run          # dbt: staging views + mart tables 생성
make dbt-test           # not_null/unique 등 21개 데이터 테스트
make test                # pytest (dbt 프로젝트 구조/모델 로직 검증)
```

실제로 이 순서로 전부 실행해서 검증했다 — `mart.fact_purchase` 3건, `mart.dim_product` 2건이
정상 생성되고 `dbt test`가 21/21 통과함을 확인함 (아래 "실제 검증 결과" 참고).

## 3. Airflow + Cosmos 실행

**먼저 "2. 로컬 실행"의 `make dbt-run`을 최소 한 번 실행해서 `dbt/target/manifest.json`을
만들어둬야 한다** — Airflow가 DAG을 읽을 때 이 파일을 사용한다(이유는 5-5 참고). dbt 모델을
바꾼 뒤에도 다시 실행해서 최신 상태로 갱신해야 한다.

```bash
make dbt-run          # (2번 섹션에서 이미 했다면 생략 가능) manifest.json 생성/갱신
make airflow-up       # 전체 스택 build + up (webserver: localhost:8083)
make dag-test           # poc_dbt_pipeline DAG 1회 실행
```

Airflow UI(admin/admin, http://localhost:8083)에서 `poc_dbt_pipeline` DAG을 열면 `dbt_transform`
TaskGroup 안에 `stg_pay_logs`/`stg_products`/`fact_purchase`/`dim_product`가 각각 `.run`/`.test`
개별 task로 펼쳐진 것을 볼 수 있다 — 실제로 `airflow tasks list poc_dbt_pipeline --tree`로 이
구조를, `airflow dags test poc_dbt_pipeline`으로 전체 실행 성공(`state=success`)까지 확인했다.

## 4. dbt 프로젝트 구조

```
dbt/
  dbt_project.yml            staging=view, mart=table로 자재화(materialize) 방식 지정
  profiles.yml                 postgres 연결 정보 (env_var로 host/port 주입)
  macros/generate_schema_name.sql   +schema:mart → 실제 mart 스키마에 쓰도록 오버라이드
  models/
    sources.yml                  staging.raw_* 를 dbt source로 선언
    staging/
      stg_pay_logs.sql             raw_pay_logs 정제 (currency 소문자화, NULL 필터)
      stg_products.sql              raw_products 정제
    mart/
      fact_purchase.sql               incremental upsert (last_update_date 워터마크)
      dim_product.sql                  full-refresh table
```

## 5. 설계 상 고민점 (리뷰하며 실제로 발견하고 고친 버그)

리뷰 과정에서 "문서엔 맞는데 실행하면 안 되는" 버그 2개를 실제로 재현·수정했다 — 둘 다 코드만
읽어서는 못 잡고, 실제로 돌려봐야만 드러나는 종류였다.

### 5-1. 포트 충돌로 애초에 기동이 안 됨

이 프로젝트는 `02-airflow-poc`의 docker-compose를 베이스로 만들어졌는데, 포트를 안 바꿔서
Mongo(`27019`)는 `02-airflow-poc`와, Postgres(`55434`)는 `03-mcp-poc`와 충돌했다. 실제로
`docker compose up`을 돌려보니:

```
Error: Bind for 0.0.0.0:55434 failed: port is already allocated
```

이 저장소는 "POC끼리 완전히 독립적으로 돈다"(DB/포트를 공유하지 않는다)는 원칙이 있는데, 이걸
어긴 것. Mongo `27020`, Postgres `55435`로 바꿔서 해결했다(`docker-compose.yml`, `.env.example`).

| POC | Mongo 포트 | Postgres 포트 |
|---|---|---|
| 01 | 27018 | 55432 |
| 02 | 27019 | 55433 |
| 03 | - | 55434 |
| **05 (이 POC)** | **27020** | **55435** |

### 5-2. incremental 워터마크가 데이터를 조용히 누락시킬 수 있었음 (수정함)

`mart/fact_purchase.sql`의 원래 로직은 "`mart.fact_purchase`에 지금 저장된 것 중 가장 최신
시각보다 더 최신인 row만" staging에서 읽어오는 방식이었다:

```sql
WHERE last_update_date > (SELECT MAX(last_update_date) FROM {{ this }})
```

문제는 `extract_pay_logs.py`가 MongoDB에서 데이터를 뽑아올 때 **시간순으로 정렬하지 않는다**는
점이다. 그래서 한 번의 extract 배치 안에도 `last_update_date`가 뒤죽박죽 섞여 들어올 수 있다.
이 상태에서 위 워터마크 필터를 쓰면:

- mart 테이블에 이미 `last_update_date = 8/10`인 row가 있다고 하자.
- 이번 extract에서 `last_update_date = 8/5`인 **새 row**(mart에는 한 번도 안 들어간 row)가
  들어왔다.
- 필터 조건이 "8/10보다 최신인 것만"이라서, 이 8/5짜리 새 row는 **영원히 mart에 안 들어간다.
  에러도 안 나고 조용히 누락된다.**

이건 dbt 커뮤니티에서 잘 알려진 "타겟 테이블 자신의 MAX값을 워터마크로 쓰면 안전하지 않다"는
함정이다. 02-airflow-poc의 원본 SQL(`transform/001_fact_purchase.sql`)은 이 문제가 없었는데,
매번 staging 테이블 **전체**를 다시 스캔하면서 row 단위로 "저장된 것보다 최신일 때만 덮어쓴다"는
조건(freshness guard)을 걸었기 때문이다 — 소스를 필터링하는 게 아니라 쓰기 시점에 조건을
걸어서, 순서가 뒤섞여도 안전했다.

**수정**: dbt의 표준 대응인 "lookback window"를 추가했다 — 워터마크보다 1일 전 구간까지 다시
스캔해서, `delete+insert`가 `unique_key`(id) 기준으로 안전하게 덮어쓰게 했다.

```sql
WHERE last_update_date > (
    SELECT COALESCE(MAX(last_update_date), '1970-01-01'::timestamptz)
    FROM {{ this }}
) - INTERVAL '1 day'
```

수정 후 실제로 재실행해서 데이터 손실/중복 없이 3건 그대로 유지되는 것, `dbt test` 21/21이
계속 통과하는 것을 확인했다. (완벽한 해결책은 아니다 — 1일보다 더 늦게 도착하는 업데이트는
여전히 놓칠 수 있다. 프로덕션이라면 워터마크를 mart 테이블이 아니라 별도 상태 테이블에 저장하고
extract가 실제로 처리한 범위를 정확히 기록하는 게 맞다. 이 POC 스코프에선 "이 함정이 존재한다"는
것을 보여주는 선에서 표준 완화책만 적용했다.)

### 5-3. `mart_reader`/`mart_writer` role은 만들어지지만 실제로는 안 쓰임 (의도된 것, 안 고침)

Alembic 마이그레이션이 `mart_reader`/`mart_writer` Postgres role을 만들고 권한도 부여하지만,
실제 extract/dbt 연결은 전부 슈퍼유저 `poc` 계정으로 이루어진다. 처음엔 버그로 의심했으나,
`02-airflow-poc`에도 똑같은 패턴이 있는 걸 확인했다 — **의도된 설계**다. POC 단계에선
extract/transform을 슈퍼유저로 편하게 돌리고, role 분리는 이후 "조회 계층"(예: `03-mcp-poc`의
`mart_reader_engineer`/`mart_reader_viewer`)에서 실제로 쓰기 위해 미리 만들어두는 패턴이다.

### 5-4. `airflow-init`이 admin 계정을 실제로는 못 만들고 있었음 (수정함)

`docker-compose.yml`의 `airflow-init` 서비스가 `airflow users create ...` 명령으로 admin 계정을
만드는데, YAML을 여러 줄로 쪼개면서 들여쓰기가 줄마다 계속 깊어지는 형태로 썼다:

```yaml
command: >-
  -c "airflow db migrate &&
      airflow users create --username admin --password admin
        --firstname poc --lastname poc --role Admin
        --email admin@example.com || true"
```

YAML의 `>-`(접힌 블록 스칼라)는 들여쓰기가 앞줄과 똑같을 때만 줄바꿈을 공백으로 바꿔서 이어
붙인다. 한 단계라도 더 들여쓰면 그 줄바꿈은 원래대로 남는다. 위 코드는 줄마다 들여쓰기가 계속
깊어져서, 실제로는 줄바꿈이 살아있는 채로 bash에 전달됐다. bash 입장에서 "airflow users create
--username admin --password admin"까지만 하나의 명령이고, 그 다음 줄 "--firstname poc..."는
`&&`나 `\`로 안 이어져 있으니 **완전히 새로운 명령**으로 해석된다 — `--firstname`이라는
이름의 명령을 실행하려다 "command not found"로 죽는다.

실제로 확인해보니 `admin` 계정이 정말 생성 안 되고 있었다(`SELECT username FROM ab_user;`가
0 rows). 전체를 한 줄로 합쳐서 고쳤고, 재기동 후 계정이 실제로 생기는 것까지 DB에서 확인했다.

### 5-5. Cosmos가 DAG 파싱 시점에 바로 죽고 있었음 (수정함, 가장 어려웠던 문제)

`Dockerfile.airflow`가 `dbt-postgres`와 `astronomer-cosmos`를 Airflow 컨테이너 자체에 같이
설치하는데, 이 조합은 애초에 성립할 수 없었다:

- `apache/airflow:2.9.3` 베이스 이미지는 구글 클라우드 관련 provider 패키지를 잔뜩 깔고
  있는데, 이것들이 `protobuf<5`(또는 `<6`)를 요구한다.
- 반면 `dbt-postgres`가 끌고 오는 `dbt-core`(1.12.0)는 `protobuf>=6.0`을 요구한다.
- **이 둘을 동시에 만족하는 protobuf 버전이 아예 없다.**

`pip install`은 경고만 띄우고 설치를 강행했는데, 실제로 Airflow가 DAG 파일을 읽는 시점(Cosmos가
`dbt ls`로 모델 목록을 가져오는 단계)에 이 충돌이 런타임 에러로 터졌다:

```
cosmos.dbt.graph.CosmosLoadDbtException: ... due to the error:
stderr: MessageToJson() got an unexpected keyword argument 'always_print_fields_with_no_presence'
```

즉 **`poc_dbt_pipeline` DAG 자체가 Airflow 화면에 아예 못 뜨는 상태**였다(`airflow dags
list-import-errors`로 재현 확인). 표준 해법 두 가지를 같이 적용했다:

1. **DAG 파싱은 `dbt ls`를 실행하는 대신 미리 만들어둔 `dbt/target/manifest.json`을 읽게 함**
   (`ProjectConfig(manifest_path=...)`). Cosmos가 manifest가 있으면 `dbt ls`를 아예 안 부른다 —
   Airflow 자신의 protobuf와 충돌할 일이 없어진다. 대신 dbt 모델을 바꿀 때마다
   `make dbt-run`(또는 `dbt parse`)을 한 번 실행해서 manifest를 최신화해야 한다(`dbt/target/`은
   gitignore돼 있어서 새로 clone하면 이 과정이 꼭 필요하다 — 실행 방법 섹션에 반영함).
2. **실제 dbt 실행(task 단계)은 `ExecutionMode.VIRTUALENV`로 격리**. Cosmos가 매 실행마다
   `dbt-postgres`를 Airflow와 완전히 분리된 별도 가상환경(`/tmp/dbt_venv`)에 설치해서 돌린다 —
   그래서 `Dockerfile.airflow`에는 이제 `dbt-postgres`를 아예 안 깐다.

수정 후 `airflow dags test poc_dbt_pipeline`을 실제로 돌려서 `DagRun Finished ... state=success`,
`mart.fact_purchase`(3건)/`mart.dim_product`(2건)가 Airflow를 통해 정상 생성되는 것까지 확인했다.

### 5-6. `docker compose down`이 데이터를 통째로 날림 (버그 아님, 문서화만 함)

Postgres/Mongo 둘 다 데이터 디렉터리를 영속 볼륨으로 안 잡아뒀다(`init/` 스크립트만 bind mount).
그래서 `docker compose down`(볼륨 삭제 옵션 `-v` 없이도) 한 번이면 시드부터 다시 해야 한다.
POC 성격상 의도적으로 그렇게 둔 것으로 보이며(매번 깨끗한 상태에서 재현 가능해야 하니까)
고치지 않았다 — 대신 "컨테이너를 내렸다 올리면 `make seed`부터 다시 해야 한다"는 걸
알려주는 목적으로 여기 남긴다.

### 5-7. venv를 여러 task가 공유하게 했더니 병렬 실행 중 pip가 깨짐 (수정함)

5-5에서 `ExecutionMode.VIRTUALENV`를 도입하며 처음엔 `virtualenv_dir=Path("/tmp/dbt_venv")`로
모든 task가 같은 가상환경을 재사용(캐싱)하게 했다 — 매번 `dbt-postgres`를 새로 설치하면
느리니까. 그런데 `stg_pay_logs`와 `stg_products`는 서로 의존관계가 없어서 **실제로 동시에
실행**되고, 이 둘이 같은 venv에 동시에 `pip install`을 시도하면서 서로 파일을 덮어써 pip
자체가 망가졌다:

```
subprocess.CalledProcessError: Command '['/tmp/dbt_venv/bin/pip', 'install', 'dbt-postgres==1.11.0']'
returned non-zero exit status 1.
ModuleNotFoundError: No module named 'pip._internal.models.installation_report'
```

Cosmos에 잠금장치(lock)가 있긴 했지만 완전히 막아주지 못했다. `virtualenv_dir`을 아예 안
지정하는 걸로 고쳤다 — 그러면 Cosmos가 task마다 독립된 임시 venv를 새로 만들어서 공유 자체가
없어진다. 모델 4개짜리 이 POC에서는 매번 새로 설치해도 몇 초 차이라 속도보다 정확성을 택했다.

### 5-8. Airflow 자체 메타데이터 DB에서도 병렬 실행 경합이 남 (수정함)

5-7을 고친 뒤에도 실제 트리거(`airflow dags trigger`, 즉 사용자가 웹 UI에서 "재생" 버튼을
누르는 것과 동일한 경로)로 돌리면 또 실패했다 — 이번엔 우리 mart DB가 아니라 **Airflow 자신의
메타데이터 DB**에서:

```
psycopg2.errors.UniqueViolation: duplicate key value violates unique constraint "todr_pkey"
DETAIL: Key (dataset_id, dag_id, task_id)=(1, poc_dbt_pipeline, dbt_transform.stg_products.run)
already exists.
```

원인: Cosmos는 기본적으로 dbt 모델 하나하나를 Airflow의 "Dataset"(다른 DAG가 "이 테이블이
바뀌면 알려줘"라고 구독할 수 있는 기능)으로 자동 등록한다. 그런데 이 안전한 등록 방식은
Airflow 2.10 이상에서만 쓸 수 있고, 우리가 쓰는 Airflow 2.9.3에서는 Cosmos 자체 코드가
"이 버전에서는 알려진 한계가 있다"고 명시한 예전 방식(`register_dataset()`, Cosmos 이슈
#522)으로 대체된다. 이 예전 방식이 병렬 실행 중 같은 행을 두 task가 동시에 쓰려다 충돌한 것
— 실제 스케줄러로 트리거했을 때만 재현되고, `airflow dags test`(단순화된 테스트 실행기)로는
안 재현돼서 처음엔 원인 찾기 헷갈렸다.

이 POC엔 dbt 모델 변경을 구독하는 다른 DAG가 없어서, `RenderConfig(emit_datasets=False)`로
이 Dataset 자동 등록 기능 자체를 껐다. 수정 후 실제 스케줄러 트리거로 재현해서 11개 task
전부 성공(`stg_pay_logs.run`/`stg_products.run`이 정확히 같은 시각에 병렬로 실행되는 것도
확인)하는 것까지 검증했다.

## 6. 실제 검증 결과 (2026-08-05, 로컬 재현)

```
$ make dbt-run
...
3 of 4 OK created sql incremental model mart.fact_purchase ..... [INSERT 0 2]
4 of 4 OK created sql table model mart.dim_product .............. [SELECT 2]
Done. PASS=4 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=4

$ make dbt-test
...
Done. PASS=21 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=21

$ make test
7 passed in 2.63s
```

`mart.fact_purchase`(3건), `mart.dim_product`(2건) 실제 조회 결과까지 확인함. `staging.*`가
dbt의 기본 스키마 네이밍(`dbt_staging` 등)이 아니라 정확히 `staging` 스키마에 뷰로 생성되는
것도 확인 — `macros/generate_schema_name.sql`의 오버라이드가 실제로 동작한다는 뜻.

**Airflow + Cosmos 경로도 실제 스케줄러로 최종 재현함** (5-4~5-8의 수정 전부 반영 후):

```
$ docker exec ...-airflow-init-1 (admin 계정 생성 로그)
Added user admin
User "admin" created with role "Admin"

$ airflow dags list-import-errors
No data found

$ airflow tasks list poc_dbt_pipeline --tree
<Task(BashOperator): migrate>
    <Task(BashOperator): extract_pay_logs>
        <Task(DbtRunVirtualenvOperator): dbt_transform.stg_pay_logs.run>
            <Task(DbtTestVirtualenvOperator): dbt_transform.stg_pay_logs.test>
                <Task(DbtRunVirtualenvOperator): dbt_transform.fact_purchase.run>
                    ...
    (dim_product, stg_products 동일 패턴)

# airflow dags test(단순화된 테스트 실행기)가 아니라, 웹 UI에서 트리거하는 것과 동일한
# 실제 스케줄러 경로(airflow dags trigger)로 검증 — 5-8의 경합은 airflow dags test로는
# 재현이 안 됐어서 실제 경로 검증이 꼭 필요했다.
$ airflow dags trigger poc_dbt_pipeline
$ airflow tasks states-for-dag-run poc_dbt_pipeline 2026-08-05T06:26:29+00:00
... (11개 task 전부 success, stg_pay_logs.run/stg_products.run이 정확히 같은 시각에 병렬 실행)

$ psql -c "SELECT count(*) FROM mart.fact_purchase" -c "SELECT count(*) FROM mart.dim_product"
 fact_purchase | dim_product
       3       |     2
```

## 7. 알려진 POC 스코프 한계

- incremental lookback이 1일 이상 늦게 도착하는 업데이트는 여전히 놓칠 수 있음 (5-2 참고)
- `mart_reader`/`mart_writer` role은 현재 미사용 — 향후 조회 계층을 붙일 때를 위한 준비
- dbt 테스트는 `not_null`/`unique` 등 기본 제네릭 테스트만 있고, 비즈니스 로직 검증(예: 금액이
  음수면 안 됨) 커스텀 테스트는 없음
- Airflow DAG은 `dbt/target/manifest.json`이 미리 존재해야만 파싱된다(5-5) — dbt 모델을 바꾸고
  `make dbt-run`을 안 하면 Airflow 화면에 옛날 모델 구조가 그대로 남는다(자동 동기화 안 됨)
- Postgres/Mongo에 영속 볼륨이 없어서 `docker compose down`만 해도 데이터가 전부 사라진다(5-6)
  — 매번 `make seed`부터 다시 해야 함
- `airflow dags test`는 실제 스케줄러 경로와 스케줄링 방식이 달라서, 병렬 task 경합 같은 문제를
  못 잡아낼 수 있다(5-8에서 실제로 그랬음) — 병렬성이 얽힌 문제를 검증할 땐 `airflow dags
  trigger` + `airflow tasks states-for-dag-run`으로 실제 스케줄러 경로를 써야 신뢰할 수 있다
- Dataset 자동 등록(lineage 추적)을 꺼놨다(5-8) — 이 dbt 모델 변경을 구독하는 다른 DAG를 만들
  계획이 있다면, Airflow를 2.10 이상으로 올리고 다시 켜는 걸 고려해야 함
