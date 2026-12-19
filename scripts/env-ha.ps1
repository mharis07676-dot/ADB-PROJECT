# Point the Python tools at the three-site lab (docker-compose.ha.yml).
# Usage (PowerShell, from the project folder):   . .\scripts\env-ha.ps1
$env:DATABASE_URL  = "postgresql://safenest:safenest@localhost:5000/safenest?sslmode=require"   # HAProxy -> current primary
$env:PATRONI_A_URL = "http://localhost:8008"                                                    # Lahore REST API
$env:PATRONI_B_URL = "http://localhost:8009"                                                    # Karachi REST API
$env:SITE_C_DSN    = "postgresql://safenest:safenest@localhost:5435/safenest"                   # Cloud replica
Write-Host "SafeNest: environment set for the HA lab (primary via HAProxy :5000)"
