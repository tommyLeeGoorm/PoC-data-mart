.PHONY: cluster build deploy seed e2e down

# --cni=calico 고정이 이 타깃의 존재 이유(스펙 6-2) — 빠지면 NetworkPolicy(Task 20)가
# apply는 성공하지만 조용히 무효화된다.
# --memory=7168 --cpus=4: 스펙 6-0 예상치(6GB/2cpu)는 정상 상태 기준이라 부족했다
# (실측 — Airflow scheduler가 Cosmos DAG 파싱 + extract/dbt task Pod 동시 실행 시
# OOMKilled·CPU 포화 반복). 이 값이 실제로 안정적으로 돌아간 최소치다.
cluster:
	minikube start --cpus=4 --memory=7168 --cni=calico

build:
	eval $$(minikube docker-env) && \
	docker build -f docker/Dockerfile.extract -t poc06-extract:latest . && \
	docker build -f docker/Dockerfile.dbt -t poc06-dbt:latest . && \
	docker build -f docker/Dockerfile.airflow -t poc06-airflow:latest . && \
	docker build -t poc06-mcp:latest ./mcp && \
	docker build -t poc06-web:latest ./web

# namespace → secret → postgres → mongo → (alembic 마이그레이션) → keycloak → airflow →
# mcp → web → networkpolicy 순(스펙 6-1: Postgres가 keycloak/airflow DB를 갖고 있어야
# 그 위의 컴포넌트가 뜬다). alembic은 이미지가 아니라 로컬 venv로 postgres에 직접 붙는다
# (port-forward) — Alembic이 소유하는 건 인프라 스키마뿐, dbt 이미지 실행과는 무관하다.
deploy:
	kubectl apply -f k8s/00-namespace.yaml
	@test -f k8s/01-secrets.yaml || (echo "k8s/01-secrets.yaml 없음 — k8s/01-secrets.example.yaml을 복사해 채우세요" && exit 1)
	kubectl apply -f k8s/01-secrets.yaml
	kubectl apply -f k8s/10-postgres.yaml
	kubectl apply -f k8s/11-mongo.yaml
	kubectl wait --for=condition=ready pod -l app=postgres -n poc06 --timeout=180s
	kubectl wait --for=condition=ready pod -l app=mongo -n poc06 --timeout=180s
	kubectl port-forward svc/postgres 55436:5432 -n poc06 & \
	  PF=$$!; sleep 3; \
	  POSTGRES_DSN="postgresql+psycopg2://poc:poc@localhost:55436/poc_mart" \
	    .venv/bin/alembic -c mart/alembic.ini upgrade head; \
	  kill $$PF
	kubectl create configmap keycloak-realm -n poc06 \
	  --from-file=realm-export.json=keycloak/realm-export.json \
	  --dry-run=client -o yaml | kubectl apply -f -
	kubectl apply -f k8s/20-keycloak.yaml
	kubectl wait --for=condition=ready pod -l app=keycloak -n poc06 --timeout=180s
	kubectl apply -f k8s/30-airflow-rbac.yaml
	kubectl apply -f k8s/31-airflow.yaml
	kubectl wait --for=condition=ready pod -l app=airflow-scheduler -n poc06 --timeout=180s
	kubectl wait --for=condition=ready pod -l app=airflow-webserver -n poc06 --timeout=180s
	bash scripts/gen_tls_cert.sh
	kubectl apply -f k8s/40-mcp.yaml
	kubectl apply -f k8s/41-web-chat.yaml
	kubectl wait --for=condition=ready pod -l app=mcp -n poc06 --timeout=120s
	kubectl wait --for=condition=ready pod -l app=web-chat -n poc06 --timeout=120s
	kubectl apply -f k8s/50-networkpolicy.yaml

# 클러스터 내 test_data Mongo에만 쓴다 — dev Mongo(goorm_pay/goorm_ide)는 읽기 전용이라
# 절대 건드리지 않는다(스펙 1-5/3-2). 멱등(test_ 접두어만 지우고 재삽입)이라 반복 실행 가능.
seed:
	kubectl port-forward svc/mongo 27018:27017 -n poc06 & \
	  PF=$$!; sleep 3; \
	  MONGO_URI_LOCAL="mongodb://localhost:27018/test_data" .venv/bin/python -m seed.seed_test_data; \
	  kill $$PF

e2e:
	.venv/bin/pytest tests/test_end_to_end.py -v

down:
	minikube delete
	@echo "01~05번 POC의 docker-compose 스택은 별도로 'docker compose down'하세요(Prerequisites)."
