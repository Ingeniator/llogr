#!/bin/bash

# import secrets
echo "INFO: Importing secrets"
test -f $GET_SECRETS_FILE && source $GET_SECRETS_FILE

echo "INFO: Starting service"

mkdir -p /tmp/data

if [[ -f ./dist/entrypoint/entrypoint ]]; then 
    ./dist/entrypoint/entrypoint   
else 
    python3 entrypoint.py;
fi
