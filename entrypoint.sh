#!/bin/sh

if [ "$TARGET" = "server" ]; then
    echo "Starting server..."
    exec ./go_etl

else
    echo "No valid TARGET specified. Exiting."
    exit 1
fi
