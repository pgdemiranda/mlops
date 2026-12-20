#!/bin/sh
set -eu

mc alias set local "${S3_ENDPOINT}" "${SILO_ROOT_USER}" "${SILO_ROOT_PASSWORD}" >/dev/null
mc mb --ignore-existing "local/${S3_BUCKET}" >/dev/null
