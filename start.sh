#!/bin/bash

echo "INFO: Starting service"

mkdir -p /tmp/data

if [[ -f ./dist/entrypoint/entrypoint ]]; then 
    ./dist/entrypoint/entrypoint   
else 
    python3 entrypoint.py;
fi