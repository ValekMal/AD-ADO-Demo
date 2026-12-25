# run: .\start_REST.ps1 -count_from 10 -count_to 100
param(
    [Parameter(Mandatory = $true)]
    [string]$count_from,

    [Parameter(Mandatory = $true)]
    [string]$count_to
)

$baseUrl  = "http://mva-ado-node-1.vm.presale.vk.adsw.io:8080"
$dagId    = "UNI_demo_count"
$username = "admin"
$password = "DemoAirflow123"

# 1. Get JWT token dynamically
$authBody = @{
    username = $username
    password = $password
} | ConvertTo-Json

$token = (Invoke-RestMethod -Uri "$baseUrl/auth/token" `
    -Method Post `
    -ContentType "application/json" `
    -Body $authBody).access_token

# 2. Build headers and dynamic payload
$headers = @{
    "Authorization" = "Bearer $token"
    "Content-Type"  = "application/json"
}

$runBody = @{
    logical_date = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ss.fffZ")
    conf         = @{
        count_from = $count_from
        count_to   = $count_to
    }
} | ConvertTo-Json

# 3. Trigger the DAG
Invoke-RestMethod -Uri "$baseUrl/api/v2/dags/$dagId/dagRuns" `
    -Method Post `
    -Headers $headers `
    -Body $runBody
