#!/usr/bin/env bash
# Failure / partition tests of the three-site lab (report 5.4 - 5.6). Needs: docker compose -f docker-compose.ha.yml up -d
cd "$(dirname "$0")/.." && . scripts/env-ha.sh && python -m scripts.failure_tests "$@"
