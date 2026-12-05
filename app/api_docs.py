"""API 문서 화면(Scalar).

FastAPI 기본 문서(Swagger UI /docs, ReDoc /redoc)는 끄고, /docs 에서 Scalar 로 같은 OpenAPI 문서(/openapi.json)를 보여 준다.
Scalar 스크립트는 jsDelivr 에서 버전을 고정해 받고, 무결성 해시(SRI)로 받은 파일이 그 버전 그대로인지 브라우저가 확인한다.
"""
import html
import json

from fastapi import FastAPI
from fastapi.responses import HTMLResponse

SCALAR_VERSION = "1.87.0"
SCALAR_SCRIPT = f"https://cdn.jsdelivr.net/npm/@scalar/api-reference@{SCALAR_VERSION}/dist/browser/standalone.js"
SCALAR_INTEGRITY = "sha384-+sgZYb2eSTs2GLw3iFI0qYbCoogQntMNTpDj7r+JdL53zyrzVGjlh2zhF9SPmc7M"


def scalar_html(title: str, openapi_url: str) -> str:
    config = {
        "url": openapi_url,
        "agent": {"disabled": True},  # AI 질문 기능은 문서를 Scalar 서버로 올리므로 끈다
        "telemetry": False,
        "showDeveloperTools": "never",
    }
    return f"""<!doctype html>
<html lang="ko">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{html.escape(title)}</title>
</head>
<body>
<div id="app"></div>
<script src="{SCALAR_SCRIPT}" integrity="{SCALAR_INTEGRITY}" crossorigin="anonymous"></script>
<script>Scalar.createApiReference("#app", {json.dumps(config)});</script>
</body>
</html>
"""


def add_scalar_docs(app: FastAPI, path: str = "/docs") -> None:
    """앱에 Scalar 문서 화면을 붙인다. 앱은 docs_url=None, redoc_url=None 으로 만든다."""

    @app.get(path, include_in_schema=False)
    def scalar_docs() -> HTMLResponse:
        return HTMLResponse(
            scalar_html(f"{app.title} 문서", app.openapi_url or "/openapi.json"),
            headers={"Cache-Control": "no-cache"},
        )
