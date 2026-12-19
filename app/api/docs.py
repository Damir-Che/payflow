"""Страницы документации: Scalar на /docs и Swagger UI на /swagger.

Обе умеют подставлять ключ (DOCS_PREAUTHORIZE_API_KEY). Ключ попадает в HTML, поэтому только для dev/демо.
"""

from __future__ import annotations

import json
from typing import Any

from fastapi.responses import HTMLResponse
from scalar_fastapi import AgentScalarConfig, get_scalar_api_reference

SECURITY_SCHEME_NAME = "ApiKeyAuth"

# версии точные: скрипт с CDN видит ключ API
SCALAR_JS_URL = "https://cdn.jsdelivr.net/npm/@scalar/api-reference@1.89.0/dist/browser/standalone.js"
SWAGGER_UI_URL = "https://cdn.jsdelivr.net/npm/swagger-ui-dist@5.36.0"


def scalar_html(schema: dict[str, Any], *, title: str, preauthorized_key: str | None) -> HTMLResponse:
    authentication: dict[str, Any] = {"preferredSecurityScheme": SECURITY_SCHEME_NAME}
    if preauthorized_key is not None:
        authentication["securitySchemes"] = {SECURITY_SCHEME_NAME: {"value": preauthorized_key}}

    return get_scalar_api_reference(
        content=schema,
        title=title,
        scalar_js_url=SCALAR_JS_URL,
        scalar_favicon_url="data:,",
        authentication=authentication,
        order_schema_properties_by="preserve",
        default_open_all_tags=True,
        default_http_client="shell/curl",
        # запросы идут из браузера прямо на этот API: через чужой прокси утёк бы X-API-Key
        scalar_proxy_url="",
        # всё, что обращается к сервисам Scalar или ведёт на них
        telemetry=False,
        agent=AgentScalarConfig(disabled=True),
        hide_open_in_ai_links=True,
        hide_client_button=True,
        show_developer_tools="never",
        overrides={
            "mcp": {"disabled": True},
            "localization": {
                "locale": "ru",
                # стандартное «Выбранный тип аутентификации: ...» налезает на заголовок блока
                "translations": {"apiClient": {"authSelector": {"selectedType": "{type}"}}},
            },
        },
    )


_SWAGGER_PAGE = """<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<link rel="icon" href="data:,">
<link rel="stylesheet" href="{cdn}/swagger-ui.css">
<title>{title}</title>
</head>
<body>
<div id="swagger-ui"></div>
<script src="{cdn}/swagger-ui-bundle.js"></script>
<script>
const preauthorizedKey = {key_json};
const ui = SwaggerUIBundle({{
  spec: {schema_json},
  dom_id: "#swagger-ui",
  layout: "BaseLayout",
  deepLinking: true,
  presets: [SwaggerUIBundle.presets.apis, SwaggerUIBundle.SwaggerUIStandalonePreset],
  onComplete: () => {{
    if (preauthorizedKey) {{
      ui.preauthorizeApiKey({scheme_json}, preauthorizedKey);
    }}
  }},
}});
</script>
</body>
</html>
"""


def swagger_ui_html(schema: dict[str, Any], *, title: str, preauthorized_key: str | None) -> HTMLResponse:
    page = _SWAGGER_PAGE.format(
        cdn=SWAGGER_UI_URL,
        title=title,
        key_json=_script_json(preauthorized_key),
        schema_json=_script_json(schema),
        scheme_json=_script_json(SECURITY_SCHEME_NAME),
    )
    return HTMLResponse(page)


def _script_json(value: object) -> str:
    # "</script>" внутри строки закрыл бы тег
    return json.dumps(value).replace("<", "\\u003c")
