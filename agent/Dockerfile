# Официальный образ Microsoft Playwright с предустановленным Python и Chromium
# (все системные библиотеки, шрифты и браузер уже внутри — собирается за секунды)
FROM mcr.microsoft.com/playwright/python:v1.52.0-noble

# Устанавливаем boto3, playwright и ffmpeg (для покадрового разбора видео при необходимости)
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg \
    && rm -rf /var/lib/apt/lists/*
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && python -c "import boto3, playwright; print('Deps OK')"

# Копируем код агентского харнеса и общую библиотеку bot_lib
COPY bot_lib /app/bot_lib
COPY agent_worker.py /app/agent_worker.py

# Создаём рабочую песочницу /workspace и переключаемся на непривилегированного пользователя (security best practice)
RUN mkdir -p /workspace && chown -R pwuser:pwuser /app /workspace
USER pwuser
WORKDIR /workspace

# -u отключает буферизацию stdout, чтобы логи сразу попадали в CloudWatch Logs
CMD ["python", "-u", "/app/agent_worker.py"]
