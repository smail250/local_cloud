$token = aws ssm get-parameter --name "/local-cloud-bot/telegram-bot-token" --with-decryption --region eu-central-1 --query "Parameter.Value" --output text
$secret = aws ssm get-parameter --name "/local-cloud-bot/tg-webhook-secret" --with-decryption --region eu-central-1 --query "Parameter.Value" --output text
$webhookUrl = terraform output -raw api_gateway_webhook_url
$body = @{ url = $webhookUrl; secret_token = $secret } | ConvertTo-Json -Compress
Invoke-RestMethod -Method Post -Uri "https://api.telegram.org/bot$token/setWebhook" -ContentType "application/json" -Body $body
Invoke-RestMethod -Method Get -Uri "https://api.telegram.org/bot$token/getWebhookInfo"
Remove-Variable token, secret