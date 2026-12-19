# Point the Python tools at the three-site lab (docker-compose.ha.yml).
# Usage (bash, from the project folder):   source scripts/env-ha.sh
export DATABASE_URL="postgresql://safenest:safenest@localhost:5000/safenest?sslmode=require"   # HAProxy -> current primary
export PATRONI_A_URL="http://localhost:8008"                                                   # Lahore REST API
export PATRONI_B_URL="http://localhost:8009"                                                   # Karachi REST API
export SITE_C_DSN="postgresql://safenest:safenest@localhost:5435/safenest"                     # Cloud replica
echo "SafeNest: environment set for the HA lab (primary via HAProxy :5000)"
