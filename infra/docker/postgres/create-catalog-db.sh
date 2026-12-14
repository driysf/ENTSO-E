#!/bin/sh
# Runs once, when the data volume is first created.
set -eu
createdb --username "$POSTGRES_USER" catalog
