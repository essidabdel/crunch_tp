# Campagne des 12 runs imposes (section 7 du sujet).
#
# Ordre EXACT du PDF : 4 runs en 1w, down/up, 4 runs en 2w, down/up, 4 runs en 4w.
# Chaque run ajoute une ligne a data/out/runs.csv avec le parallelisme reellement
# vu par Spark (2, puis 4, puis 8).
#
# Usage : .\scripts\run_campaign.ps1
#         .\scripts\run_campaign.ps1 -Variantes @("2w","4w")   # reprise partielle
#
# Duree : compter 15-30 min par run top100 sur 168 fichiers, moins pour monument.

param(
    [string]$Mois = "2026-06",
    [string[]]$Variantes = @("1w", "2w", "4w"),
    [int]$AttenteWorkers = 30
)

$ErrorActionPreference = "Stop"
$racine = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
Set-Location $racine

# Les 4 runs de chaque variante, dans l'ordre impose par la section 7
$campagne = @{
    "1w" = @(
        @("top100"),
        @("monument", "Tour_Eiffel"),
        @("monument", "Sagrada_Família"),
        @("top100")
    )
    "2w" = @(
        @("top100"),
        @("monument", "Sagrada_Família"),
        @("monument", "Mont-Saint-Michel"),
        @("top100")
    )
    "4w" = @(
        @("top100"),
        @("monument", "Mont-Saint-Michel"),
        @("monument", "Tour_Eiffel"),
        @("top100")
    )
}

function Attendre-Workers {
    param([int]$Attendus)
    $limite = (Get-Date).AddSeconds(180)
    while ((Get-Date) -lt $limite) {
        try {
            $info = Invoke-RestMethod "http://localhost:8080/json/" -TimeoutSec 10
            $vivants = @($info.workers | Where-Object { $_.state -eq "ALIVE" }).Count
            if ($vivants -ge $Attendus) {
                Write-Host ("  workers ALIVE = {0}, coeurs = {1}" -f $vivants, $info.cores)
                return $true
            }
        } catch { }
        Start-Sleep -Seconds 5
    }
    Write-Host "  ATTENTION : les workers attendus ne se sont pas enregistres a temps"
    return $false
}

$journal = Join-Path $racine "scripts\campaign.log"
"=== campagne demarree $(Get-Date -Format s) ===" | Out-File $journal -Append -Encoding utf8

$numero = 0
foreach ($v in $Variantes) {
    $compose = "docker-compose.$v.yml"
    $nbWorkers = [int]($v -replace "w", "")

    Write-Host ""
    Write-Host "=============================================="
    Write-Host " VARIANTE $v ($nbWorkers worker(s))"
    Write-Host "=============================================="

    docker compose -f $compose down | Out-Null
    docker compose -f $compose up -d | Out-Null
    Start-Sleep -Seconds $AttenteWorkers
    Attendre-Workers -Attendus $nbWorkers | Out-Null

    foreach ($run in $campagne[$v]) {
        $numero++
        $job = $run[0]
        $args = @($job, $Mois) + $run[1..($run.Count - 1)]
        $args = $args | Where-Object { $_ -ne $null }

        Write-Host ""
        Write-Host ("--- run #{0} ({1}) : python run_job.py {2}" -f $numero, $v, ($args -join " "))
        $t0 = Get-Date
        & python run_job.py @args
        $rc = $LASTEXITCODE
        $duree = ((Get-Date) - $t0).TotalSeconds

        $ligne = "run #{0} variante={1} cmd='{2}' rc={3} duree_hote={4:N1}s" -f `
                 $numero, $v, ($args -join " "), $rc, $duree
        $ligne | Out-File $journal -Append -Encoding utf8
        Write-Host ("    -> rc={0}, {1:N1}s" -f $rc, $duree)

        if ($rc -ne 0) {
            Write-Host "    ECHEC : la campagne s'arrete pour que tu puisses diagnostiquer."
            Write-Host "    Reprise : .\scripts\run_campaign.ps1 -Variantes @('$v')"
            exit 1
        }
    }
}

Write-Host ""
Write-Host "=============================================="
Write-Host " CAMPAGNE TERMINEE"
Write-Host "=============================================="
$runs = Import-Csv (Join-Path $racine "data\out\runs.csv")
Write-Host ("lignes dans runs.csv : {0} (attendu 12)" -f $runs.Count)
$runs | Group-Object parallelism | ForEach-Object {
    Write-Host ("  parallelism={0} -> {1} run(s)" -f $_.Name, $_.Count)
}
Write-Host ""
Write-Host "Arret du cluster :"
Write-Host ("  docker compose -f docker-compose.{0}.yml down" -f $Variantes[-1])
