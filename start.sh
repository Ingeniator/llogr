#!/bin/bash

# import secrets
echo "INFO: Importing secrets"
# Проверяем существование переменной окружения и файла одновременно
if [[ ! -z "$GET_SECRETS_FILE" && -f "$GET_SECRETS_FILE" ]]; then
    # Если файл существует, импортируем содержимое
    source "$GET_SECRETS_FILE"
else
    # Сообщаем, что переменная среды не установлена или файл отсутствует
    echo "INFO: GET_SECRETS_FILE=\"$GET_SECRETS_FILE\" environment variable is not set or the file does not exist. Skipping secret import."
fi

echo "INFO: Starting service"

mkdir -p /tmp/data

if [[ -f ./dist/entrypoint/entrypoint ]]; then 
    ./dist/entrypoint/entrypoint   
else 
    python3 entrypoint.py;
fi
