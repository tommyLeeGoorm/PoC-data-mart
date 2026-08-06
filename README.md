## 전체 아키텍쳐

```mermaid
flowchart TB
    subgraph Src["데이터 소스"]
        DevPay[("dev goorm_pay<br/>pay_logs, products<br/>읽기 전용")]
        DevIde[("dev goorm_ide<br/>users, lectures<br/>읽기 전용")]
        LocalMongo[("로컬 Mongo<br/>테스트 데이터")]
    end

    subgraph Pipe["적재 파이프라인 (Airflow + Cosmos)"]
        Extract["extract (Python)<br/>화이트리스트 projection<br/>토큰·비번은 아예 안 읽음"]
        Staging[("Postgres staging<br/>raw_pay_logs, raw_products<br/>raw_users, raw_lectures")]
        Dbt["dbt 모델<br/>여기서 이름을 정직하게 개명"]
        Mart[("Postgres mart<br/>fact_purchase, dim_user<br/>dim_lecture, dim_product")]
    end

    subgraph App["애플리케이션 (로컬 k8s)"]
        MCP["MCP 서버<br/>query_mart / list_mart_tables<br/>+ get_schema_guide ★신규<br/>Keycloak JWT(aud 검증)<br/>role별 PG 권한 · 감사로그"]
        Web["웹 채팅 백엔드<br/>Keycloak PKCE 로그인<br/>TokenHub 호출"]
        UI["브라우저 채팅 UI"]
    end

    KC["Keycloak"]
    TH["TokenHub<br/>(사내 LLM 게이트웨이)"]

    DevPay --> Extract
    DevIde --> Extract
    LocalMongo --> Extract
    Extract --> Staging --> Dbt --> Mart
    Mart --> MCP
    MCP -->|"TLS + NetworkPolicy<br/>ClusterIP(외부 노출 X)"| Web
    Web --> UI
    Web <-->|"PKCE"| KC
    MCP -->|"JWT 검증"| KC
    Web <-->|"x-client-id"| TH

    style Dbt fill:#1f2d1f,stroke:#61af6c
    style MCP fill:#1f2d3d,stroke:#61afef

```
