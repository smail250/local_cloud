resource "aws_apigatewayv2_api" "bot_api" {
  name          = "local-cloud-bot-api"
  protocol_type = "HTTP"
}

# Вариант A: API Gateway HTTP v2 -> лёгкая Lambda webhook-router.
# Она первыми строками проверяет X-Telegram-Bot-Api-Secret-Token, извлекает user_id из JSON-тела
# и отправляет сообщение в local-cloud-bot-queue.fifo с динамическим MessageGroupId = "user-<uid>".
resource "aws_apigatewayv2_integration" "webhook_router_integration" {
  api_id                 = aws_apigatewayv2_api.bot_api.id
  integration_type       = "AWS_PROXY"
  integration_uri        = aws_lambda_function.webhook_router.invoke_arn
  payload_format_version = "2.0"
}

resource "aws_lambda_permission" "allow_apigw_webhook_router" {
  statement_id  = "AllowAPIGatewayInvokeWebhookRouter"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.webhook_router.function_name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_apigatewayv2_api.bot_api.execution_arn}/*/*"
}

resource "aws_apigatewayv2_route" "sqs_route" {
  api_id    = aws_apigatewayv2_api.bot_api.id
  route_key = "POST /send-message"
  target    = "integrations/${aws_apigatewayv2_integration.webhook_router_integration.id}"
}

# =============================================================================
# МОБИЛЬНЫЙ HTTPS-ПОРТАЛ АВТОРИЗАЦИИ (/auth/telethon и /oauth/google/*)
# Обслуживается изолированной Lambda local-cloud-bot-telethon (с Layer telethon+cryptg)
# и записывает секреты напрямую в AWS SSM Parameter Store (SecureString).
# =============================================================================
resource "aws_apigatewayv2_integration" "auth_portal_integration" {
  api_id                 = aws_apigatewayv2_api.bot_api.id
  integration_type       = "AWS_PROXY"
  integration_uri        = aws_lambda_function.telethon_worker.invoke_arn
  payload_format_version = "2.0"
}

resource "aws_lambda_permission" "allow_apigw_auth_portal" {
  statement_id  = "AllowAPIGatewayInvokeAuthPortal"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.telethon_worker.function_name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_apigatewayv2_api.bot_api.execution_arn}/*/*"
}

resource "aws_apigatewayv2_route" "auth_telethon_get" {
  api_id    = aws_apigatewayv2_api.bot_api.id
  route_key = "GET /auth/telethon"
  target    = "integrations/${aws_apigatewayv2_integration.auth_portal_integration.id}"
}

resource "aws_apigatewayv2_route" "auth_telethon_post" {
  api_id    = aws_apigatewayv2_api.bot_api.id
  route_key = "POST /auth/telethon"
  target    = "integrations/${aws_apigatewayv2_integration.auth_portal_integration.id}"
}

resource "aws_apigatewayv2_route" "oauth_google_start_get" {
  api_id    = aws_apigatewayv2_api.bot_api.id
  route_key = "GET /oauth/google/start"
  target    = "integrations/${aws_apigatewayv2_integration.auth_portal_integration.id}"
}

resource "aws_apigatewayv2_route" "oauth_google_start_post" {
  api_id    = aws_apigatewayv2_api.bot_api.id
  route_key = "POST /oauth/google/start"
  target    = "integrations/${aws_apigatewayv2_integration.auth_portal_integration.id}"
}

resource "aws_apigatewayv2_route" "oauth_google_client_post" {
  api_id    = aws_apigatewayv2_api.bot_api.id
  route_key = "POST /oauth/google/client"
  target    = "integrations/${aws_apigatewayv2_integration.auth_portal_integration.id}"
}

resource "aws_apigatewayv2_route" "oauth_google_callback_get" {
  api_id    = aws_apigatewayv2_api.bot_api.id
  route_key = "GET /oauth/google/callback"
  target    = "integrations/${aws_apigatewayv2_integration.auth_portal_integration.id}"
}

resource "aws_apigatewayv2_stage" "bot_stage" {
  api_id      = aws_apigatewayv2_api.bot_api.id
  name        = "$default"
  auto_deploy = true
  default_route_settings {
    throttling_burst_limit = 100
    throttling_rate_limit  = 50
  }
}
