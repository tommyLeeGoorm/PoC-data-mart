#!/usr/bin/env bash
# 자체 서명 TLS 인증서 생성 + k8s Secret 등록 (스펙 5-3).
# MCP 서버(Service/mcp)와 web-chat이 이 인증서로 클러스터 내부 통신을 암호화한다.
# 생성물(*.key/*.crt)은 .gitignore로 커밋 차단(Task 1).
set -euo pipefail

NAMESPACE="poc06"
OUT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/.tls"
mkdir -p "$OUT_DIR"

# mcp Service의 클러스터 내부 FQDN들을 SAN에 전부 넣는다 — 짧은 이름(mcp)과 전체
# FQDN(mcp.poc06.svc.cluster.local) 양쪽으로 접속하는 클라이언트가 다 있어서다.
openssl req -x509 -nodes -newkey rsa:2048 \
  -keyout "$OUT_DIR/tls.key" \
  -out "$OUT_DIR/tls.crt" \
  -days 365 \
  -subj "/CN=mcp.poc06.svc.cluster.local" \
  -addext "subjectAltName=DNS:mcp,DNS:mcp.poc06.svc.cluster.local,DNS:localhost"

kubectl create secret tls poc06-tls \
  --namespace "$NAMESPACE" \
  --cert="$OUT_DIR/tls.crt" \
  --key="$OUT_DIR/tls.key" \
  --dry-run=client -o yaml | kubectl apply -f -

echo "poc06-tls Secret ready in namespace $NAMESPACE (cert: $OUT_DIR/tls.crt)"
