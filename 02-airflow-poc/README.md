# 2차 POC: Airflow 배치 오케스트레이션

1차 POC(`../01-script-PoC/`)와 동일한 incremental-extract + freshness-guard-UPSERT 패턴을,
`goorm_pay` 실 스키마(`pay_logs`/`products`)에 맞춰 재구현하고 Airflow(`LocalExecutor`)로
스케줄링 + reconciliation 안전망을 검증하는 POC.

- 설계 스펙: [`../docs/superpowers/specs/2026-08-03-airflow-batch-poc-design.md`](../docs/superpowers/specs/2026-08-03-airflow-batch-poc-design.md)
- 실 스키마 조사 결과: [`../docs/superpowers/specs/2026-08-03-goorm-pay-mongodb-schema.md`](../docs/superpowers/specs/2026-08-03-goorm-pay-mongodb-schema.md)
- 구현 계획: [`../docs/superpowers/plans/2026-08-03-airflow-batch-poc.md`](../docs/superpowers/plans/2026-08-03-airflow-batch-poc.md)

## 전체 아키텍처

```mermaid
flowchart TB
    subgraph Mongo["MongoDB (로컬, dev_goorm_pay 실 스키마로 시딩)"]
        PL["pay_logs<br/>(결제 기록)"]
        PR["products<br/>(레거시+v2 스키마 혼재)"]
    end

    subgraph Postgres["Postgres — staging 스키마"]
        RPL["staging.raw_pay_logs"]
        RPR["staging.raw_products"]
    end

    subgraph Mart["Postgres — mart 스키마"]
        FP["mart.fact_purchase"]
        DP["mart.dim_product"]
        PS["mart.pipeline_state<br/>(watermark 기록)"]
    end

    PL -->|"extract_pay_logs.py<br/>(incremental, updatedAt watermark,<br/>PII 필드 projection 제외)"| RPL
    PR -->|"extract_products.py<br/>(always full-refresh,<br/>레거시/v2 정규화)"| RPR

    RPL -->|"001_fact_purchase.sql<br/>(freshness-guard UPSERT)"| FP
    RPR -->|"002_dim_product.sql<br/>(단순 UPSERT, watermark 없음)"| DP

    PL -.->|"count + max(updatedAt) 비교"| Reconcile
    PR -.->|"count 비교"| Reconcile
    RPL -.-> Reconcile
    RPR -.-> Reconcile
    Reconcile["reconcile.py<br/>(드리프트 발견 시 실패로 표면화,<br/>자동 복구는 안 함)"]

    FP --> Query["query/lookup_by_user.py<br/>(개인 구매 조회)"]

    style Reconcile fill:#3d1f1f,stroke:#e06c75
```

Airflow DAG `poc_pipeline`이 위 흐름을 매일 1회(`@daily`) 순서대로 실행합니다:

```mermaid
flowchart LR
    A["extract_pay_logs"] --> B["extract_products"] --> C["transform"] --> D["reconcile"]
```

각 task는 `BashOperator`로 `python -m <module>`을 그대로 실행합니다 — extract/transform/reconcile
코드 어디에도 `airflow` 패키지를 import하지 않습니다 (Airflow는 순수 오케스트레이션 계층이라는 원칙).

## 데이터 흐름 단계별 설명

1. **extract** — MongoDB에서 필요한 필드만 골라 Postgres `staging` 스키마로 복사합니다.
   - `pay_logs`는 `updatedAt` 기준 incremental extract (매번 마지막 처리 시점 이후 것만 가져옴).
     `pgRaw`(PG사 원본 응답), `cardNumber`, `refundRequestUserId`는 Mongo projection 단계에서
     아예 조회 자체를 안 함 (PII/민감정보가 파이프라인에 들어오지 않도록).
   - `products`는 항상 full-refresh — 레거시(2018~, snake_case) 문서엔 신뢰 가능한 타임스탬프가
     없어서 incremental이 불가능하기 때문. 대신 `_normalize()`가 `doc.get("id") or doc.get("product_id")`
     식으로 레거시/v2 두 스키마를 하나의 형태로 합칩니다.
2. **transform** — `staging.raw_*`를 `mart.fact_purchase`/`mart.dim_product`로 옮깁니다.
   - `fact_purchase`는 freshness-guard UPSERT (`WHERE last_update_date < EXCLUDED.last_update_date`) —
     오래된 데이터가 최신 mart 값을 덮어쓰지 못하게 막음.
   - `dim_product`는 신뢰 가능한 watermark가 없어서 guard 없이 항상 최신 staging 값이 이김.
3. **reconcile** — Mongo 원본과 staging을 비교해서 드리프트(개수 불일치, watermark 불일치)를
   감지합니다. **감지만 하고 자동 복구는 하지 않습니다** — 실패를 표면화해서 사람이 알아채게
   만드는 것까지가 이번 POC의 목표입니다 (CDC 없이도 "배치가 실제로 다 반영됐는지" 확인하는 안전망).

## 설계 상 고민점 (Open Design Considerations)

구현하면서 나온, 정답이 하나로 정해지지 않은 트레이드오프들을 기록해둡니다.

### staging 레이어가 정말 필요한가?

현재 `transform/001_fact_purchase.sql`은 `staging.raw_pay_logs`를 `mart.fact_purchase`로
컬럼 이름 변경 없이 그대로 복사만 합니다 (필드 정규화는 이미 Python extract 단계에서 끝남).
그래서 "SQL 단계에서 실질적인 변환이 거의 없는데 왜 staging을 따로 두나?"라는 질문이 자연스럽게
나옵니다.

- **staging을 유지하는 이유**: (1) Airflow의 `extract`/`transform` task가 서로 독립적으로
  재시도 가능해야 하는데, 그러려면 extract 결과가 어딘가 영속적으로 남아있어야 함 (안 그러면
  transform만 재시도할 때마다 Mongo를 다시 긁어야 함). (2) `reconcile`이 "extract가 문제인지
  transform이 문제인지"를 구분하려면 Mongo↔staging, staging↔mart를 각각 비교할 수 있는 지점이
  필요함 (현재는 전자만 구현, 후자는 안 함). (3) 나중에 transform에 join/집계/비즈니스 룰이
  추가될 걸 대비한 여지.
- **없어도 되는 이유**: 지금 이 POC 규모에서는 extract가 바로 mart에 (freshness guard도
  Python으로) 써도 결과는 동일함. staging은 "당장 필요"보다는 "1차 POC 패턴 계승 + 미래
  확장 대비"라는 선투자 성격이 강함 — YAGNI 관점에서는 과할 수 있음.

결론은 아직 안 냈고, 이후 확장(3차 POC 등)에서 실제로 staging이 쓰이는 사례가 생기는지 보고
판단하기로 함.

### extract 결과를 메모리에 들고 있다가 transform에 바로 넘기면 안 되나?

"staging에 썼다가 transform이 다시 읽어오는 대신, extract가 결과를 메모리(리스트)로 들고 있다가
그대로 transform에 넘겨주면 SQL 왕복을 아낄 수 있지 않나?"라는 아이디어. 직관은 맞지만 **Airflow의
task 경계** 때문에 그대로는 안 된다.

- `extract_pay_logs`와 `transform`은 서로 다른 Airflow task이고, 각각 **별도 OS 프로세스**로
  실행된다(바로 위 PythonOperator 논의와 같은 이유). 프로세스 A가 메모리에 들고 있는 파이썬
  리스트는 프로세스 A가 끝나는 순간 사라지고, 프로세스 B는 절대 접근할 수 없다.
- Airflow에서 task끼리 값을 주고받는 공식 방법은 XCom인데, 이것도 내부적으로는 Airflow
  메타데이터 DB에 값을 저장했다가 다음 task가 다시 읽는 방식이라 "DB를 안 거친다"는 목적 자체를
  못 이룬다. 게다가 XCom은 작은 메타데이터용으로 설계돼서(Postgres 백엔드 기준 대략 수십 KB
  제한) 전체 row 리스트를 담기엔 애초에 용도가 아니다.
- **유일하게 되는 방법**: extract와 transform을 아예 하나의 task(하나의 프로세스)로 합치는 것.
  이건 실제로 가능한 설계이고, 사실상 위의 "staging이 정말 필요한가" 고민과 같은 지점으로
  다시 돌아온다 — staging을 없애는 것과 "메모리로 직접 넘기는 것"은 결국 같은 리팩터링이다.

**트레이드오프**: 지금 규모(`transform`이 `INSERT ... SELECT` 한 줄)에서는 SQL 왕복 비용 자체가
무시할 수준이라, 합쳐도 손해는 거의 없다. 하지만 (1) 합치면 transform 로직만 버그 수정 후
재실행하고 싶을 때도 Mongo를 다시 긁어야 하고 — 실 dev 클러스터는 여러 서비스가 공유하는
자원이라 불필요한 재조회가 부담일 수 있음(이번 세션 초반에 확인한 사실), (2) `reconcile`이
"extract가 문제인지 transform이 문제인지"를 구분할 지점(Mongo↔staging)이 사라짐. 즉 이 판단은
"SQL 쿼리 1번의 비용" 문제가 아니라 "Mongo를 재조회해야 하는 빈도"와 "장애 원인을 구분할 수
있는지"의 문제로 봐야 한다.

### 컬렉션이 100개면 병렬 실행은 어떻게 하나?

지금 `poc_pipeline`은 DAG 하나 안에 `pay_logs`/`products` 두 컬렉션이 순차 체인(`>>`)으로 박혀
있습니다. 컬렉션이 100개가 되면 이 안에 task 100개를 다 우겨넣고 병렬 브랜치를 그릴 것 같지만,
실제 프로덕션(`goorm-data-engineering-main/airflow/`, 옛 DA팀 레포)을 보면 그렇게 안 합니다.

**실제로 확인한 패턴**: `dags/custom_dags/` 아래에 `dag-mongo-goorm_pay-pay_logs.py`,
`dag-mongo-goorm_ide-lectures.py`처럼 **컬렉션 하나당 DAG 파일 하나**가 있고, 총 103개 파일이
전부 이런 10줄짜리입니다:

```python
# dag-mongo-goorm_pay-pay_logs.py (실제 파일, 요약 없이 원본 그대로)
from custom_package.etl_mongo import create_dag_etl_mongo
from airflow import DAG

create_dag_etl_mongo(
    source='mongo',
    database='goorm_pay',
    collection='pay_logs',
    redshift_table_name='goorm_pay.pay_info',
    dag_owner='ezra_oh'
)
```

`create_dag_etl_mongo(...)`는 `custom_package/etl_mongo.py`에 정의된 **DAG 팩토리 함수**로,
호출할 때마다 `dag_id = f"etl-{source}-{database}-{collection}"` 형태의 독립된 DAG를 하나
찍어냅니다. 즉 "병렬 실행"은 한 DAG 안에서 코드로 짜는 게 아니라, **Airflow 스케줄러가 애초에
독립적인 DAG 100개를 동시에 굴리는 것**으로 해결됩니다. 각 DAG는 자기만의 스케줄/재시도/파라미터를
가지고, 서로의 실행 여부와 무관하게 동작합니다.

이 패턴을 우리 POC에 적용한다면: `extract_pay_logs.py`/`extract_products.py`처럼 컬렉션별
스크립트를 매번 새로 쓰는 대신, `dags/poc_pipeline.py`를 컬렉션 목록을 순회하며
`create_dag(collection_name, ...)`을 호출하는 **팩토리 함수**로 바꾸는 게 다음 확장 방향이 될 것
같습니다.

### 그럼 동시에 몇 개까지 돌아가는 건가 — 자원은 누가 제한하나?

DAG를 100개로 늘려도 "동시에 몇 개까지 실제로 실행되는지"는 Airflow의 스케줄러/실행기 레벨
설정이 결정합니다 (앱 코드가 직접 세는 게 아님):

- `parallelism` (전역, 클러스터 전체에서 동시 실행 가능한 task instance 총 개수)
- `max_active_tasks_per_dag` / DAG별 `concurrency` (DAG 하나가 동시에 띄울 수 있는 task 수)
- `max_active_runs` (같은 DAG의 여러 실행(run)이 겹칠 수 있는지)
- **Pool** — "이 그룹의 task는 동시에 N개까지만" 같은 논리적 자원 그룹. 예를 들어 MongoDB
  커넥션을 너무 많이 열지 않도록 `mongo_extract_pool` 같은 걸 만들어서 모든 extract task가
  거기 소속되게 하면, DAG가 몇 개든 MongoDB로 가는 동시 연결 수는 항상 N개로 제한됩니다.

즉 "task마다 자원을 너무 많이 차지하면?"에 대한 프로덕션의 답은 두 가지입니다: (1) 애초에 무거운
작업(Spark 집계 등)은 Airflow worker 안에서 안 돌리고 별도 컴퓨팅 클러스터로 넘긴다 (바로 아래
항목), (2) 그래도 남는 가벼운 task들은 Pool/parallelism 설정으로 동시 실행 개수 자체를 제한한다.

### Airflow가 실제로 데이터 처리를 하는가?

레퍼런스 레포를 보면 **아니오**입니다. `etl_mongo.py`의 태스크들을 보면:

```python
emr_start_job_operator = EmrServerlessStartJobOperator(
    task_id="start-emr-job",
    application_id=emr_app_id,
    job_driver={"sparkSubmit": {"entryPoint": f"s3://.../etl-{self.name}.py", ...}},
    ...
)
```

Airflow는 **EMR Serverless(관리형 Spark)에게 "이 스크립트를 돌려라"라고 job을 제출하고 결과를
기다리기만** 합니다. 실제 MongoDB→S3 추출, Parquet 변환, Redshift COPY 같은 무거운 연산은 전부
별도 Spark 클러스터에서 일어나고, Airflow worker 프로세스는 그동안 API 호출/폴링만 하니까 CPU/메모리를
거의 안 씁니다. 그래서 "extract→transform→reconcile을 DAG 안에서 병렬로 돌리면 자원을 많이
먹지 않나"라는 질문 자체가 프로덕션에서는 성립하지 않습니다 — **무거운 일은 Airflow 밖에서
일어나기 때문**입니다.

우리 POC는 지금 반대입니다: `extract_pay_logs.py` 등이 Airflow worker 컨테이너 **안에서**
직접 pymongo/psycopg2로 실행됩니다. 데이터가 몇 건 안 되는 POC 규모라 문제없지만, 데이터가
커지면 이 구조는 그대로 못 씁니다 — 다음 항목(Operator 선택)이 바로 이 확장 지점과 연결됩니다.

### "스크립트는 Airflow를 몰라야 한다" 원칙은 왜 나왔나

이 프로젝트만의 특이한 규칙이 아니라, 1차 POC(`01-script-PoC/`) 설계 때부터 있던 제약("Airflow는
순수 오케스트레이션 계층")이 그대로 이어진 것이고, 데이터 엔지니어링에서 흔히 "DAG는 얇게(thin
DAGs), 비즈니스 로직은 DAG 밖에"라고 부르는 일반적인 원칙과 같은 맥락이다. 이렇게 하면:

- **Airflow 없이 테스트 가능** — 지금 pytest 18개가 Airflow 컨테이너 없이 다 통과하는 이유가
  이것. 함수가 Airflow의 task context(`**context`)를 몰라도 되니 순수 함수로 테스트할 수 있음.
- **로컬 디버깅이 쉬움** — 문제가 생기면 Airflow 로그를 뒤지는 대신 `python -m extract.extract_pay_logs`를
  터미널에서 그대로 실행해서 원인을 볼 수 있음.
- **오케스트레이터를 바꿔도 로직은 안 바뀜** — "언제/어떤 순서로/실패시 재시도"(오케스트레이션)와
  "실제로 뭘 하는지"(비즈니스 로직)는 변하는 속도가 다른 별개의 관심사.

### BashOperator 대신 PythonOperator, 혹은 KubernetesPodOperator는?

**PythonOperator는 절대 "의미없는" Operator가 아니다** — 먼저 정정할 게 있다. Airflow는
`LocalExecutor`든 뭐든 **task마다 별도 OS 프로세스**로 실행한다(`BashOperator`든
`PythonOperator`든 이미 서로 격리되어 있음 — "PythonOperator를 쓰면 다른 task까지 위험해진다"는
건 틀린 주장이니 주의). `PythonOperator`(그리고 후속 `@task` TaskFlow API)는 실제로 Airflow에서
가장 널리 쓰이는 Operator 중 하나이고, 다음 경우엔 오히려 이게 정답에 가깝다:

- **XCom** — task 사이에 값을 직접 주고받고 싶을 때. `BashOperator`는 stdout 파싱 같은 걸로
  억지로 해야 하지만 `PythonOperator`는 함수의 리턴값이 자연스럽게 다음 task로 전달됨.
- **동적 task 생성**(Dynamic Task Mapping, `.expand()`) — "컬렉션 목록을 런타임에 받아서 그
  개수만큼 task를 만들어라" 같은 건 파이썬 콜러블이라야 자연스러움.
- **Airflow 자체에만 의미 있는 로직** — 레퍼런스 레포의 `emr_create_app`이 정확히 이 경우.
  "UI에서 준 `params['create_emr_app']`이 True일 때만 EMR 앱을 만들어라"는, 애초에 Airflow
  밖에서는 존재할 이유가 없는 로직이라 억지로 독립 스크립트로 뽑을 필요가 없음.

**그럼 우리는 왜 BashOperator를 골랐나 — 진짜 이유**:

1. **DAG 파싱 비용.** Airflow 스케줄러는 모든 DAG 파일을 주기적으로 계속 다시 읽는다. `PythonOperator`를
   쓰려면 DAG 파일 최상단에 `from extract.extract_pay_logs import main`처럼 **반드시 import**해야
   하는데, 그러면 `pymongo`/`sqlalchemy` 같은 무거운 의존성이 **스케줄러가 파싱할 때마다** 매번
   로드된다. `BashOperator`는 `bash_command`가 그냥 문자열이라 아무것도 import 안 함. 컬렉션이
   100개(DAG 파일 100개)가 되면 이 차이가 스케줄러 전체의 DAG 처리 지연으로 누적될 수 있음.
2. **`make extract`와 100% 동일한 실행 경로.** `BashOperator`는 사람이 터미널에서 치는 명령어를
   말 그대로 실행하지만, `PythonOperator`는 그 함수를 Airflow의 task 프로세스 안에서 직접
   호출하는 거라 미묘하게 다르게 동작할 여지(예: `logging.basicConfig()`를 여러 곳에서 호출할 때의
   핸들러 중복 등록)가 생김.

정리: `PythonOperator`가 나빠서가 아니라, 둘이 최적화하는 지점이 다르다. Airflow 안에서 값을
주고받거나 Airflow 전용 로직을 짤 땐 `PythonOperator`, "스크립트가 Airflow 유무와 무관하게
완전히 동일하게 동작해야 한다"를 우선할 땐 `BashOperator` — 이번엔 후자를 우선했다.

**KubernetesPodOperator** — 이건 레퍼런스 레포 어디에도 안 쓰이고 있어서(`grep`으로 전체 확인),
아직 이 팀도 안 가본 길입니다. 개념은: task 하나가 **자기만의 Pod**로 뜹니다. 즉:

- task마다 `resources: {requests: {cpu, memory}, limits: {cpu, memory}}`를 K8s 스펙으로
  명시적으로 선언할 수 있어서, "이 task가 자원을 너무 많이 쓰면?"이라는 질문에 대한 답이
  Airflow 설정이 아니라 **쿠버네티스 스케줄러의 표준 자원 격리**로 넘어갑니다.
- task마다 완전히 독립된 컨테이너라 Airflow worker 프로세스 자체의 자원과 무관합니다
  (`LocalExecutor`는 결국 다 같은 worker 프로세스/컨테이너를 공유).
- 컬렉션마다 다른 이미지(예: 무거운 pandas 처리가 필요한 컬렉션만 별도 이미지)를 쓸 수도 있음.
- 트레이드오프: Pod가 뜨는 데 시간이 걸려서 (이미지 pull, 스케줄링) `BashOperator`보다 task 시작이
  느립니다. 그리고 K8s 클러스터·이미지 레지스트리·RBAC·(DB에 접근하려면) 네트워크 정책까지
  신경 쓸 게 늘어나서 디버깅 표면이 넓어집니다.

말씀하신 "추후 쿠버네티스에 올릴 것"과 정확히 맞아떨어지는 지점이라, `KubernetesExecutor` +
`KubernetesPodOperator` 조합은 3차 POC 후보로 남겨두는 게 좋을 것 같습니다 — 이 레포에도
참고할 기존 사례가 없어서, 새로 검증이 필요한 영역입니다.

### 레퍼런스 레포에서 가져올 것 / 안 가져올 것

`/Users/taek/Desktop/goorm/goorm-data-engineering-main/airflow`를 훑어보고 판단한 것:

**가져오면 좋은 것**
- **DAG 팩토리 함수 패턴** — 컬렉션이 늘어날 때 DAG 파일이 아니라 팩토리 호출 한 줄만 늘리는 구조.
- **`params`로 런타임에 `etl_mode`(full_refresh/incremental/backfill) 선택** — 지금 우리는
  `ETL_MODE` 환경변수로 고정해뒀는데, Airflow UI에서 트리거할 때 파라미터로 고를 수 있게 하면
  드리프트 복구용 수동 백필이 훨씬 편해짐.
- **`on_failure_callback`으로 Slack 알림** — 우리 스펙은 "Airflow UI에서 실패를 확인하는 것으로
  충분"하다고 범위를 좁혔지만(설계 스펙의 Scope-out 참고), 이건 로컬 POC라서 그런 거고 실제
  운영에서는 이 패턴이 바로 필요해질 것.

**안 가져와도 되는 것**
- **EMR Serverless(Spark)/Redshift 특화 로직** — 우리 데이터 볼륨(수백~수천 건)엔 Spark
  클러스터가 과함. 데이터가 훨씬 커지기 전까지는 지금처럼 Airflow worker 안에서 직접
  처리해도 충분.
- **MongoDB URI를 `env_key` 분기로 여러 서비스(goorm_ide/goorm_pay/arkain 등)에 맞춰 조립하는
  로직** — 지금은 컬렉션이 2개뿐이라 `.env` 하나로 충분, 컬렉션이 실제로 늘어날 때 다시 볼 것.

## 1차 POC와의 차이

- 데이터 소스: mock(`purchases`/`enrollments`) → 실 스키마(`pay_logs`/`products`, `goorm_pay` DB 기준)
- `enrollments` 개념 폐기 ("결제 완료 = 수강 시작" 구조라 별도 컬렉션이 없음)
- `products`는 레거시(2018~, snake_case)/v2(2024~, camelCase) 스키마가 공존 — extract 단계에서 정규화
- 사람이 `make`로 수동 실행하던 것을 Airflow DAG(`poc_pipeline`)이 `@daily`로 스케줄링
- `reconcile` task 추가 — Mongo 원본과 mart 사이 드리프트를 감사하고, 발견 시 실패로 표면화
- `BashOperator`만 사용, `PythonOperator` 미사용 — 각 스크립트가 Airflow와 완전히 무관하게
  (터미널에서 `python -m ...`으로도) 독립 실행 가능해야 한다는 원칙 때문

## 로컬(스크립트만) 실행

```bash
cp .env.example .env
make up          # mongo + postgres
make migrate      # mart 스키마 생성
make seed         # 실 스키마 형태 샘플 데이터 시딩
make extract
make transform
make reconcile
make query USER_ID=u1_google
make test
```

## Airflow로 실행

`mart/`(alembic 마이그레이션)와 `seed/`는 Airflow 이미지 안에 들어있지 않습니다 — Airflow
컨테이너에는 `alembic`도 설치돼 있지 않습니다. 이건 의도된 선택입니다: `migrate`/`seed`는
컨테이너 재기동 때마다가 아니라 딱 한 번, 공유 Postgres에 대해 실행하면 되는 작업이라 굳이
Airflow 이미지를 무겁게 만들 필요가 없고, 위 "로컬(스크립트만) 실행" 섹션의 host-side
tooling(`.env`의 `localhost` 매핑 포트로 같은 `mongo`/`postgres` 컨테이너에 접근)이 이미 이
작업을 할 수 있습니다. 그래서 **`docker compose up -d --build` 전에 먼저 아래 두 단계를 host에서
실행해야 합니다**:

```bash
cp .env.example .env
make up            # mongo + postgres
make migrate        # mart/staging 스키마 생성 (staging.raw_pay_logs 등)
make seed           # 실 스키마 형태 샘플 데이터 시딩

docker compose up -d --build   # airflow-init/webserver/scheduler 추가
docker compose exec airflow-scheduler airflow dags test poc_pipeline $(date +%Y-%m-%d)
```

이 두 단계를 건너뛰면 `extract_pay_logs` task가 `staging.raw_pay_logs` 테이블이 없어서
실패합니다 (마이그레이션 미실행) — DAG 실행 전에 반드시 먼저 수행하세요.

webserver: http://localhost:8081 (admin/admin)

### 실행 화면

**DAG 목록** — `poc_pipeline`이 `@daily`로 등록되어 있고, 최근 실행 기록이 보임:

![Airflow DAG 목록](docs/screenshots/airflow-home.png)

**Graph 뷰** — 4개 task가 `extract_pay_logs → extract_products → transform → reconcile` 순서로
전부 성공(초록색)한 모습:

![Airflow Graph 뷰](docs/screenshots/airflow-graph.png)

### Postgres 접속 (DB 확인용)

VSCode 확장(PostgreSQL, SQLTools 등)이나 `psql`로 접속:

| 항목 | 값 |
|---|---|
| Host | `localhost` |
| Port | `55433` |
| Database | `poc_mart` |
| User | `poc` |
| Password | `poc` |

데이터는 `public`이 아니라 **`staging`**/**`mart`** 스키마 아래에 있습니다. Airflow 자체의
내부 메타데이터는 같은 Postgres 서버 안 별도 `airflow` database에 들어있으며(컨테이너를 새로
안 띄우기 위한 결정 — `init/001-create-airflow-db.sql` 참고), 이 프로젝트 데이터(`poc_mart`)와는
완전히 분리되어 있습니다.

**스키마 탐색기** — `poc_mart` 안에 `mart`(`dim_product`, `fact_purchase`, `pipeline_state`)와
`staging`(`raw_pay_logs`, `raw_products`) 두 스키마가 분리되어 있는 모습:

![Postgres 스키마 탐색기](docs/screenshots/db-schema-explorer.png)

**`mart.fact_purchase` 조회 결과** — 시딩된 3건. `currency`가 `krw`/`KRW`/`usd`로 제각각인 것도
(실데이터의 지저분함을 그대로 반영한 시딩) 볼 수 있음:

![fact_purchase 조회 결과](docs/screenshots/db-fact-purchase.png)
