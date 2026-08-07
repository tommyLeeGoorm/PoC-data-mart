# 06 — 통합 실데이터 POC

Mongo(dev, 읽기 전용) → Postgres 데이터 마트 → dbt(3계층) → Airflow(Cosmos KUBERNETES) →
Keycloak 인증 → MCP 서버 → 웹 채팅. 전부 k8s(minikube + Calico) 안에서 돈다. docker-compose는
쓰지 않는다.

설계 스펙: `../docs/superpowers/specs/2026-08-05-integrated-real-data-poc-design.md`
구현 계획: `../docs/superpowers/plans/2026-08-06-integrated-real-data-poc.md`

## 사전 준비

- 이전 POC(01~05)의 docker-compose 스택을 내린다. 안 내리면 minikube에 7GB를 못 준다
  (Docker Desktop 총량 7.75GB 중 이전 스택이 유휴 상태로 ~3.5GB 점유). Docker Desktop 자체의
  메모리 할당량이 7.75GB보다 작다면(Settings → Resources) 늘려야 한다 — 7GB를 minikube에
  주고 나면 호스트 오버헤드 여유가 많지 않다(실측 — 이 POC를 실제로 돌려본 결과 6GB로는
  Airflow scheduler가 반복적으로 OOMKilled됐다).
- `k8s/01-secrets.example.yaml`을 `k8s/01-secrets.yaml`로 복사해 `REPLACE_ME`를 채운다
  (dev Mongo URI는 `~/.mcp.json` 참조, Postgres role 비밀번호는 임의로 정해도 됨 — 단
  alembic 마이그레이션 기본값과 일치시키려면 `engineer_pw`/`viewer_pw`/`writer_pw` 권장).
- `06-poc/.venv`가 Python 3.12로 고정되어 있어야 한다(Airflow 2.10이 3.14를 지원 안 함).
  `uv sync` 후 `uv run pytest`로 확인.

## 실행 절차

```bash
make cluster   # minikube start --cpus=2 --memory=6144 --cni=calico
make build     # extract/dbt/airflow/mcp/web 5개 이미지를 minikube docker-env에 빌드
make deploy    # namespace→secret→postgres→mongo→alembic→keycloak→airflow→mcp→web→networkpolicy
make seed      # 클러스터 내 test_data Mongo에 검증용 데이터 삽입(dev Mongo는 안 건드림)
```

그다음 Airflow UI(포트 표 참고)에서 extract DAG 4개를 각각 1회 트리거한다(또는
`kubectl exec deploy/airflow-scheduler -- airflow dags trigger <dag_id>` 4번). 4개가 모두
끝나면 Dataset이 채워져 `dbt-transform` DAG이 자동으로 뜬다(스펙 3-4-1).

```bash
make e2e       # 파이프라인 데이터 정확성 스모크 (port-forward 먼저 열어야 함, 아래 표)
make down      # minikube delete
```

## port-forward 표 (스펙 2)

클러스터 밖에서 봐야 하는 것만 연다 — 나머지는 전부 서비스 DNS로 클러스터 내부 통신한다.

| 대상 | 명령 |
|---|---|
| 웹 채팅 UI | `kubectl port-forward svc/web-chat 3001:3001 -n poc06` |
| Airflow UI | `kubectl port-forward svc/airflow-webserver 8084:8080 -n poc06` |
| Keycloak 관리 콘솔 / 로그인 | `kubectl port-forward svc/keycloak 8085:8085 -n poc06` |
| MCP 서버 (개발자 디버깅용) | `kubectl port-forward svc/mcp 8091:8091 -n poc06` |
| Postgres (쿼리 확인용) | `kubectl port-forward svc/postgres 55436:5432 -n poc06` |

웹 채팅 로그인은 브라우저 리다이렉트가 얽힌다 — Keycloak의 issuer/redirect가 브라우저·서버
양쪽에서 `http://localhost:8085`로 동일하게 해석돼야 한다. web-chat Pod은 `hostAliases`로
`localhost`를 Keycloak Service의 고정 ClusterIP(`10.96.0.85`)로 매핑해서 이걸 해결한다
(`k8s/20-keycloak.yaml`/`k8s/41-web-chat.yaml`).

로그인 계정: `engineer1`/`engineer1pw`(marts_core/finance/education 전체 조회),
`viewer1`/`viewer1pw`(marts_finance만).

**TokenHub(LLM 응답) 관련 알려진 한계**: 로그인 → MCP 인증 → Postgres 쿼리까지는 이
로컬 minikube에서 실측 확인됐지만, web-chat이 최종 답변을 만들기 위해 호출하는
TokenHub(`tokenhub.dev-k8s.arkain.io`, 사내망 내부 ELB `10.6.x.x`)는 이 환경에서
재현 불가하다. 호스트에 VPN을 연결해도 **minikube는 Docker Desktop 안의 별도 리눅스
VM이라 호스트의 VPN 라우팅이 그 안까지 전파되지 않는다** — 호스트에서는 DNS가 정상
해석돼도(`getent`/`nslookup`으로 확인) web-chat Pod 안에서는 `EAI_AGAIN`(DNS 해석
실패) 또는 연결 타임아웃이 난다. 실제 사내 k8s 클러스터(VPN이 아니라 클러스터 자체가
사내망 안)에 배포하면 이 경계가 사라져 정상 동작할 것으로 예상되나, 로컬 minikube
POC 범위에서는 검증할 수 없다.

## dbt 계층이 staging → intermediate → marts 로 나뉜 이유

**용어부터**: `staging` **스키마**에는 두 종류가 같이 있다 — extract가 만든 `raw_*`
테이블(원본 그대로, table)과 dbt가 그 위에 얹는 `stg_*` 뷰(view). 이름이 같은
"staging"이라 헷갈리기 쉽지만, 소유자가 다르다(`raw_*`=extract, `stg_*`=dbt). 그
뒤로 `intermediate` 스키마(view), `marts_core`/`marts_finance`/`marts_education`
스키마(table, 도메인별로 분리)가 이어진다.

**"뷰 하나 더 만들지 말고 raw에서 바로 intermediate로 조인하면 안 되나?"** — 된다,
근데 중복이 생긴다. 실제 코드에서 증명되는 사례: `staging.stg_lectures`가 **두 곳에서
재사용**된다 —

```
staging.stg_lectures ──┬──▶ marts_core.dim_lecture                (직접)
                        └──▶ intermediate.int_purchase_lecture_joined ──▶ marts_core.fact_purchase (조인 재료로)
```

staging을 건너뛰면 "lectures를 어떻게 정제/개명할지"를 `dim_lecture`와
`int_purchase_lecture_joined` **두 군데에 따로** 써야 한다. staging은 "원본
하나를 정제하는 로직"을 한 곳에서 정의하는 계층이고, intermediate는 그 다음
단계로 "여러 원본을 합치는 로직"(조인·dedup)을 한 곳에서 정의하는 계층이다 —
둘 다 "같은 로직을 여러 모델에 중복 정의하지 않는다"는 동일한 목적이고, 적용
대상(원본 하나 vs 여러 원본 조합)만 다르다.

**intermediate가 실제로 막는 버그**: `int_users_deduplicated`(users.id 중복 →
last_login_date 최신만 남김, 스펙 1-4 실측 매출 2배 버그)와
`int_purchase_lecture_joined`(`pay_logs.productId = lectures.index`라는 헷갈리는
조인, 스펙 1-2)를 각각 자기 파일 + 자기 dbt test(`unique`/`not_null`,
`assert_join_matches`)로 격리해뒀다. 이 로직을 마트 모델 안에 인라인으로 썼다면
버그가 나도 "어느 마트가 실패했다"까지만 보이고 원인이 조인인지 dedup인지는
로그를 더 파야 알 수 있다.

**지금 규모에서는 값어치가 아직 다 안 보인다는 점도 정직하게**: intermediate를
직접 소비하는 마트는 사실 `fact_purchase`/`dim_user` 둘뿐이고, 나머지 4개 마트
(`daily_revenue` 등)는 intermediate가 아니라 이미 만들어진 `fact_purchase`를 다시
집계한다. 모델 13개 규모에서는 "여러 마트가 intermediate를 나눠 쓴다"는 재사용
효과가 크지 않다 — 도메인/모델 수가 늘어야 이 구조의 값어치가 확실히 드러난다
(README 스코프 한계의 "도메인 mart가 데이터 규모에 비해 과할 수 있다"와 같은 맥락).

**Pod 수 트레이드오프**(스펙 3-3-4): Cosmos `KubernetesPodOperator` 모드에서는
dbt 모델 하나 = Pod 하나다. 기본 설정(`TestBehavior.AFTER_EACH`)이면 모델당
run+test Pod이 따로 떠서 **모델 수의 2배**가 된다. 우리는 `TestBehavior.AFTER_ALL`로
테스트를 하나로 묶어 **"모델 수 + 1"**로 줄였다(13개 모델 → 26 대신 14 Pod).
대가는 "어느 모델의 테스트가 깨졌는지 Airflow 그래프가 아니라 로그를 봐야 안다"는
가시성 손해(스코프 한계 참고), 그리고 이 POC에서 실제로 겪은 Cosmos `LoadMode.CUSTOM`
+ `AFTER_ALL` 조합의 배선 버그(ARCHITECTURE.md 4절)다.

| 모델 수 | `AFTER_EACH`(기본) | `AFTER_ALL`(우리 설정) |
|---|---|---|
| 13 | 26 Pod | 14 Pod |
| 100 | 200 Pod | 101 Pod |

## 트레이드오프 / 알려진 스코프 한계 (스펙 10)

- 토큰 즉시 폐기 불가 — 5분 수명으로 노출 창을 줄이는 완화책만 적용(진짜 즉시 폐기는 매
  요청마다 Keycloak introspection이 필요해 지연/부하 트레이드오프가 큼).
- mTLS 아님 — 자체 서명 TLS(`scripts/gen_tls_cert.sh`) + NetworkPolicy 조합으로 대체.
- **NetworkPolicy는 Calico CNI 전제.** 기본 CNI로 클러스터를 만들면 이 통제가 apply는
  성공하지만 조용히 무효화된다 — `make cluster`가 `--cni=calico`를 고정하는 이유.
- `dim_product` 없음(의도적) — 결제/강의만으로 업무 질문에 충분하고, products는 v2/레거시
  필드가 섞여 있어 그대로 노출하면 혼란만 준다.
- 스키마 가이드(`mcp/schema-guide.md`)는 사람이 작성 — 자동 생성이 아니라 "언급된 모든
  스키마.테이블.컬럼이 실존하는가"를 검증하는 최신성 테스트로만 낡음을 방지한다.
- dev 데이터가 소규모(pay_logs 20건 안팎)라 성능 특성은 검증 불가.
- 이미지를 `minikube docker-env`로 빌드 — 레지스트리를 쓰지 않는다. 실제 운영에서는
  레지스트리 push/pull과 이미지 태그 전략이 추가로 필요하다.
- **단일 노드 클러스터** — 고가용성/노드 장애/Pod 재스케줄링 검증 불가. Postgres/Mongo도
  StatefulSet이지만 복제본 1개라 실질적으로 단일 인스턴스.
- **메모리 예산이 빠듯하다**(정상 상태 ~3GB, task Pod 실행 시 +~400MB) — 기존 POC 스택을
  안 내리면 클러스터가 안 뜬다.
- Keycloak은 프로덕션 모드지만 TLS는 클러스터 내부 통신에만 적용 — Keycloak 자체의
  공인 인증서/hostname 설정은 실제 운영 스코프.
- **도메인 mart가 데이터 규모에 비해 과할 수 있다** — pay_logs 20건에 도메인 2개·집계
  테이블 4개는 구조 학습 목적이 크다. 도메인/데이터가 늘어난 뒤에야 값어치가 드러난다.
- **테스트 실패 지점 가시성 양보** — dbt `TestBehavior.AFTER_ALL`이라 어느 모델 테스트가
  깨졌는지 Airflow 그래프가 아니라 로그를 봐야 안다(26→14 Pod로 줄인 대가).
- **Airflow 2.10 이상 필수** — Dataset 기반 DAG 연결(2.9의 Dataset 경합 버그 회피).
- DAG 팩토리(`custom_package/etl_mongo.py`)의 값어치는 컬렉션 수에 비례 — 4개로는
  "선언이 짧다" 이상을 보여주기 어렵다.
- **Slack 알람은 실패 알림만** — 성공/지연(SLA)/데이터 품질 경고는 이번 범위 밖.
- **Cosmos `LoadMode.CUSTOM` + `TestBehavior.AFTER_ALL` 조합에서 통합 테스트 태스크(`dbt_test`)가
  DAG 그래프에 배선되지 않는다**(실측 — `calculate_leaves`가 CUSTOM 파서의 `unique_id`
  포맷을 인식하지 못해 leaf 계산이 비어버림). 결과적으로 `dbt_test`가 모델 태스크들과
  의존관계 없이 즉시 실행되어, 아직 안 만들어진 테이블을 테스트하다 실패한다. 13개 모델
  태스크 자체는 정상적으로 순서대로 빌드되고 성공한다 — 영향은 "통합 테스트 커버리지
  타이밍"에 한정되고 마트 데이터 정확성에는 영향 없다(별도 `dbt build` 실행으로
  PASS=64/ERROR=0 확인 완료). 근본 해결은 `LoadMode.DBT_MANIFEST`로 전환(이미지 간
  manifest.json 동기화 인프라 필요)뿐이라 이번 POC 범위에서는 보류.
- **LocalExecutor + KubernetesPodOperator 조합은 scheduler 재시작에 취약하다**(실측) — task
  Pod을 실제로 감시하는 프로세스가 scheduler의 자식 프로세스라, scheduler가 OOM 등으로
  재시작하면 실행 중이던 태스크가 좀비(영구 `running`)로 남는다. 이 POC는 리소스를
  넉넉히(scheduler 2Gi, minikube 7GB/4cpu) 잡아 재발을 줄였지만, 프로덕션이라면
  KubernetesExecutor로 바꿔 태스크 감시 자체를 Pod 워처로 분리하는 게 근본 해결책이다.
