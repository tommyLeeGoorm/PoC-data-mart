# 06-poc 아키텍처

Task 14~21 실행 결과를 기준으로 실제 배포된 상태를 정리한다. 설계 의도는
`../docs/superpowers/specs/2026-08-05-integrated-real-data-poc-design.md`, 실행
절차는 `README.md`를 참고.

## 1. k8s 인프라 개요

전부 `poc06` 네임스페이스 안에서 서비스 DNS로 통신한다(호스트 포트 없음). 이미지 5개는
`minikube docker-env`로 로컬 빌드(레지스트리 미사용).

```mermaid
flowchart TB
    subgraph external["클러스터 밖"]
        Browser["브라우저"]
        DevMongo[("dev MongoDB\n(goorm_pay/goorm_ide, 읽기 전용)")]
        TokenHub["TokenHub\n(사내 LLM 게이트웨이)"]
    end

    subgraph poc06["namespace: poc06"]
        subgraph data["데이터 계층"]
            Postgres[("Postgres\nStatefulSet\npoc_mart/airflow/keycloak DB")]
            Mongo[("Mongo\nStatefulSet\ntest_data(local_test)")]
        end

        subgraph auth["인증"]
            Keycloak["Keycloak\nDeployment\nClusterIP 10.96.0.85\n:8080,:8085(고정)"]
        end

        subgraph orchestration["오케스트레이션"]
            Scheduler["airflow-scheduler\nLocalExecutor\n2Gi/1cpu"]
            Webserver["airflow-webserver"]
        end

        subgraph app["애플리케이션"]
            MCP["mcp\nDeployment\nHTTPS :8091\n(자체서명 TLS)"]
            WebChat["web-chat\nDeployment\n:3001\nhostAliases: localhost→10.96.0.85"]
        end

        subgraph taskpods["Task Pod(임시, KubernetesPodOperator)"]
            Extract["poc06-extract\n(컬렉션당 1 Pod)"]
            DbtPod["poc06-dbt\n(모델당 1 Pod, Cosmos)"]
        end
    end

    Browser -->|"port-forward 8085"| Keycloak
    Browser -->|"port-forward 3001"| WebChat
    WebChat -->|"hostAliases 경유\nlocalhost:8085"| Keycloak
    WebChat -->|"HTTPS + Bearer(aud=mcp-server)"| MCP
    WebChat -->|"HTTPS 외부"| TokenHub
    MCP -->|"JWKS 검증"| Keycloak
    MCP -->|"role별 DSN"| Postgres
    Keycloak --> Postgres

    Scheduler -->|"KubernetesPodOperator"| Extract
    Scheduler -->|"Cosmos KubernetesPodOperator"| DbtPod
    Extract -->|"읽기"| DevMongo
    Extract -->|"읽기"| Mongo
    Extract -->|"upsert"| Postgres
    DbtPod --> Postgres
    Webserver --> Postgres
```

### 리소스 요약 (실측, 정상 상태)

| 컴포넌트 | 종류 | 비고 |
|---|---|---|
| postgres | StatefulSet, 1 replica | poc_mart/airflow/keycloak DB 3개를 한 인스턴스에 |
| mongo | StatefulSet, 1 replica | 클러스터 내 검증용 test_data만(dev는 외부) |
| keycloak | Deployment | ClusterIP **고정 10.96.0.85**, 포트 8080+8085 이중 노출 |
| airflow-scheduler | Deployment | **2Gi/1cpu 리밋** — 실측 후 상향(아래 4절 참고) |
| airflow-webserver | Deployment | DAG 그래프 시각화 전용, task 실행과 무관 |
| mcp | Deployment | HTTPS(자체서명), ClusterIP만(Ingress 없음) |
| web-chat | Deployment | hostAliases로 Keycloak 고정 IP 참조 |
| extract/dbt task Pod | KubernetesPodOperator가 생성/삭제 | `kubernetes_pod_operator=True` 라벨로 NetworkPolicy 식별 |

minikube 컨테이너 자체는 **7GB / 4cpu**로 운영(Docker Desktop 총량 7.75GB 중 대부분).
스펙 6-0 예상치(6GB/2cpu, 정상 상태 기준)는 Cosmos DAG 파싱 피크·동시 task 실행을
반영하지 못해 실제로는 부족했다(4절 참고).

## 2. 데이터 플로우

```mermaid
flowchart LR
    subgraph mongo_src["MongoDB"]
        DevPay[("dev goorm_pay\npay_logs, products")]
        DevIde[("dev goorm_ide\nusers, lectures")]
        LocalTest[("클러스터 내 test_data\n(local_test)")]
    end

    subgraph staging["staging (원본 미러 + dbt view)"]
        RawPayLogs["raw_pay_logs"]
        RawProducts["raw_products"]
        RawUsers["raw_users"]
        RawLectures["raw_lectures"]
        StgViews["stg_* (view)"]
    end

    subgraph intermediate["intermediate"]
        IntDedup["int_users_deduplicated\n(last_login_date 기준)"]
        IntJoin["int_purchase_lecture_joined"]
    end

    subgraph core["marts_core"]
        DimUser["dim_user"]
        DimLecture["dim_lecture"]
        FactPurchase["fact_purchase"]
    end

    subgraph domain["marts_finance / marts_education"]
        DailyRevenue["daily_revenue"]
        RevByLecture["revenue_by_lecture"]
        InstructorRev["instructor_revenue"]
        LectureSales["lecture_sales_summary"]
    end

    DevPay -->|"extract\n(화이트리스트 projection)"| RawPayLogs
    DevPay --> RawProducts
    DevIde --> RawUsers
    DevIde --> RawLectures
    LocalTest -.->|"source_env=local_test 태깅"| RawPayLogs
    LocalTest -.-> RawUsers
    LocalTest -.-> RawLectures

    RawPayLogs --> StgViews
    RawProducts --> StgViews
    RawUsers --> StgViews
    RawLectures --> StgViews

    StgViews --> IntDedup
    StgViews --> IntJoin
    IntDedup --> DimUser
    StgViews --> DimLecture
    IntJoin --> FactPurchase

    FactPurchase -->|"status='COMPLETE'만"| DailyRevenue
    FactPurchase --> RevByLecture
    FactPurchase --> InstructorRev
    DimLecture --> LectureSales
    FactPurchase --> LectureSales

    DailyRevenue --> MCPQuery["MCP query_mart /\nget_schema_guide"]
    RevByLecture --> MCPQuery
    FactPurchase --> MCPQuery
    MCPQuery --> WebChatAnswer["web-chat 답변"]
```

핵심 규칙:
- **화이트리스트 projection** — extract 단계에서 명시한 필드만 Mongo에서 읽는다(민감
  필드는 애플리케이션 메모리에조차 안 올라온다).
- **개명은 intermediate/marts에서** — `productId`→`lecture_id`, `index`→`lecture_id`
  등, 마트 계층은 조인 키 이름이 이미 통일돼 있다.
- **dedup은 `int_users_deduplicated`에서** — `users.id` 중복(실측 버그)을
  `last_login_date` 최신 레코드만 남기는 방식으로 해소. `test_u_dup` 케이스로
  회귀 테스트(`tests/test_end_to_end.py`).
- **매출 필터는 `status='COMPLETE'`** — `marts_finance`/`marts_education` 집계
  테이블은 이미 필터가 적용된 채로 만들어지므로, 그 위에서 다시 필터할 필요 없다.

## 3. 인증/네트워크 흐름

```mermaid
sequenceDiagram
    participant B as 브라우저
    participant W as web-chat
    participant K as Keycloak
    participant M as MCP

    B->>W: GET /login
    W->>B: 302 → Keycloak authorize (PKCE)
    B->>K: 로그인 폼 제출
    K->>B: 302 → /callback?code=...
    B->>W: GET /callback
    W->>K: 코드 교환(hostAliases 경유 localhost:8085)
    K->>W: access_token(aud: web-chat, mcp-server 둘 다)
    W->>B: Set-Cookie session_id
    B->>W: POST /api/chat
    W->>M: HTTPS + Bearer(세션 토큰)
    M->>K: JWKS 조회(서비스 DNS keycloak:8080)
    M->>M: aud=mcp-server 검증 통과
    M->>M: role→DB role 매핑, SELECT-only 가드
    M-->>W: 쿼리 결과
    W->>TokenHub: 도구 결과 포함 재질의(외부)
    TokenHub-->>W: 최종 답변
    W-->>B: 답변
```

- **issuer 통일**: 토큰의 `iss`가 `http://localhost:8085/realms/mart-poc`로 고정(스펙
  2). 브라우저는 port-forward로, web-chat Pod은 `hostAliases`(`localhost` →
  Keycloak 고정 ClusterIP `10.96.0.85`)로 같은 주소를 본다.
- **aud 이중 발급**: `mcp-server` 클라이언트뿐 아니라 **`web-chat` 클라이언트에도**
  `aud: mcp-server` audience mapper가 붙어 있다 — web-chat이 BFF로서 사용자 세션
  토큰을 그대로 MCP 호출에 재사용하기 때문(실측: 안 붙이면 web-chat 로그인 토큰으로
  MCP를 못 부름, 403).
- **JWKS_URL ≠ ISSUER**: MCP 서버는 `iss` 비교엔 `localhost:8085`를, 실제 공개키
  fetch엔 서비스 DNS `keycloak:8080`을 쓴다 — 둘을 분리해뒀기 때문에 MCP는
  web-chat과 달리 hostAliases가 필요 없다.

## 4. 이번 세션에서 실측으로 찾아 고친 이슈

인프라를 실제로 돌려보지 않았다면 안 드러났을 것들 — 매니페스트 apply 성공은 검증이
아니라는 스펙 6-2의 교훈이 반복적으로 확인됐다.

| 증상 | 원인 | 조치 |
|---|---|---|
| mongo/postgres readinessProbe 계속 실패, 결국 노드 메모리 고갈로 apiserver 다운 | exec probe `timeoutSeconds` 기본값(1s)이 부하 시 계속 타임아웃 → kubelet이 이전 mongosh를 못 죽인 채 계속 새로 fork, 좀비 누적 | `timeoutSeconds`/`periodSeconds` 여유 있게 명시 + 컨테이너 resource limit 추가 |
| KubernetesPodOperator 태스크가 403(pods patch/events list 권한 없음) | cncf-kubernetes provider 10.x가 Pod watch 중 라벨 patch + events 폴링을 함 | RBAC Role에 `pods: patch`, `events: list/watch` 추가 |
| Airflow 이미지가 apache-airflow 2.10.5가 아니라 3.x로 설치됨 | `pip install`에 apache-airflow 버전을 안 박아서 cncf-kubernetes/cosmos 의존성 해석 중 리졸버가 조용히 상위 버전으로 끌어올림 | Dockerfile.airflow에서 `apache-airflow>=2.10,<2.11` 명시 |
| `mart_reader_engineer/viewer`가 dbt가 만든 marts 테이블을 못 읽음 | `ALTER DEFAULT PRIVILEGES`에 `FOR ROLE mart_writer`를 안 붙여서 마이그레이션 실행자(poc)의 미래 객체에만 적용됨 | 신규 마이그레이션(0003)으로 `FOR ROLE mart_writer` 명시 + 기존 테이블 소급 GRANT |
| dbt-transform 태스크가 "No such command 'dbt'" | `poc06-dbt` 이미지의 `ENTRYPOINT ["dbt"]`와 Cosmos가 만드는 arguments가 겹쳐 `dbt dbt run`이 됨 | `operator_args["cmds"] = ["dbt"]` 명시(Cosmos가 겹치는 부분을 벗겨냄) |
| dbt-transform 태스크가 "--project-dir '/opt/airflow/dbt' does not exist" | `ProjectConfig.dbt_project_path`가 스케줄러 로컬 파싱 경로인데 그대로 `--project-dir`(실행 pod 안 경로)로도 흘러감 — 실제 dbt는 `poc06-dbt` 이미지 안(`/dbt`)에서 돔 | `ProjectConfig`는 비우고 `RenderConfig.dbt_project_path`(파싱용)와 `ExecutionConfig.dbt_project_path`(실행용)로 분리 |
| `dbt_test`(AFTER_ALL 통합 테스트 태스크)가 모델보다 먼저 실행돼 실패 | `LoadMode.CUSTOM` 파서의 node `unique_id` 포맷을 Cosmos의 `calculate_leaves`가 인식 못 해 leaf 의존관계가 비어버림(Cosmos 자체 한계 — CUSTOM이 2.0에서 제거 예정인 이유 중 하나로 추정) | 근본 해결은 `LoadMode.DBT_MANIFEST` 전환(비용 큼) — 이번엔 문서화만 하고 보류. 모델 13개 자체는 정상 빌드됨 |
| Airflow scheduler가 OOMKilled 반복 | `LocalExecutor`가 task를 scheduler의 자식 프로세스로 띄우는데, Cosmos DAG 파싱(85 노드) + extract/dbt task 동시 실행 시 메모리 피크가 스펙 6-0 추정치보다 훨씬 큼 | scheduler 리밋을 1Gi→2Gi로, minikube 자체를 6GB/2cpu→7GB/4cpu로 상향(`docker update`로 즉시 반영 후 Makefile에도 고정) |
| Keycloak realm에 새 client(aud-test-client, web-chat mapper) 추가가 반영 안 됨 | `--import-realm`은 realm이 이미 DB에 있으면 `IGNORE_EXISTING`으로 **통째로 스킵** — 부분 병합이 아님 | `keycloak` DB를 DROP/CREATE 후 재기동해 fresh import 유도 |
| web-chat → TokenHub 호출이 VPN 연결 후에도 실패 | minikube는 Docker Desktop 안의 별도 리눅스 VM이라 호스트의 VPN 라우팅이 그 안까지 전파 안 됨 — 호스트에선 DNS가 풀려도(사설 IP `10.6.x.x`) Pod 안에서는 `EAI_AGAIN`/연결 타임아웃 | 로컬 minikube POC의 구조적 한계로 문서화, 수정 안 함(실제 사내 클러스터 배포 시엔 문제 자체가 없음) |

이 표 자체가 스펙 6-2/8이 강조하는 "실측 없이는 안 보인다"의 실증이다 — 위 10개
전부 로컬 파싱/유닛 테스트로는 안 잡히고 실제로 클러스터에 배포해 트리거해봐야만
드러났다.
