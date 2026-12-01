#!/usr/bin/env bash
# 홈서버에서 한 번 실행해 .env.homeserver 를 만든다.
# 이미 있으면 그대로 둔다. 값은 화면에 출력하지 않는다.
set -euo pipefail
cd "$(dirname "$(readlink -f "$0")")/.."
f=.env.homeserver
db=../_infra/secrets/db-washing_machine_db.env
if [ -f "$f" ]; then
  echo "$f 이(가) 이미 있어 그대로 둡니다."
  exit 0
fi
if [ ! -f "$db" ]; then
  echo "먼저 ~/Servers/_infra/bin/provision-db.sh washing_machine_db 를 실행하세요." >&2
  exit 1
fi
umask 077
set -a; . "$db"; set +a
{
  echo "# 홈서버 전용 설정. 저장소에 올리지 않는다."
  echo "DB_HOST=$DB_HOST"
  echo "DB_PORT=$DB_PORT"
  echo "DB_NAME=$DB_NAME"
  echo "DB_USER=$DB_USER"
  echo "DB_PASSWORD=$DB_PASSWORD"
  echo "JWT_SECRET=$(openssl rand -hex 32)"
  echo "# 화면 주소 (기본 허용 목록에 더해진다)"
  echo "CORS_ALLOW_ORIGINS=https://washcall.2jang.dev,https://washcall-web.pages.dev"
  echo "# 공개 서버에서는 가입할 때 관리자 권한을 스스로 고를 수 없게 한다"
  echo "ALLOW_ADMIN_REGISTER=0"
  echo "# 방문자가 함께 쓰는 데모 계정(학번). 같은 계정으로 여러 명이 동시에 로그인해도 서로 로그아웃되지 않는다."
  echo "SHARED_LOGIN_SNUMS=20260001"
} > "$f"
echo "$f 을(를) 만들었습니다. 항목: $(grep -oE '^[A-Z_0-9]+' "$f" | tr '\n' ' ')"
