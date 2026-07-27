# Telecharge les 168 fichiers pageviews d'un mois (7 jours x 24 heures).
#
# Sur : relancable a volonte. Un fichier n'est considere comme acquis que si sa
# taille locale == Content-Length distant. Tout fichier partiel ou de taille
# incorrecte est SUPPRIME puis retelecharge -- c'est exactement le piege qui a
# produit un .gz tronque et un .gz concatene lors du premier essai manuel.
#
# Usage : .\scripts\fetch_data.ps1
#         .\scripts\fetch_data.ps1 -Mois "2026-06" -Jours 1..7

param(
    [string]$Mois = "2026-06",
    [int[]]$Jours = (1..7)
)

$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"

$annee = $Mois.Split("-")[0]
$mm = $Mois.Split("-")[1]
$dest = Join-Path $PSScriptRoot "..\data\raw\$Mois"
New-Item -ItemType Directory -Force -Path $dest | Out-Null
$dest = (Resolve-Path $dest).Path

$attendus = @()
foreach ($j in $Jours) {
    foreach ($h in 0..23) {
        $attendus += ("pageviews-{0}{1}{2:d2}-{3:d2}0000.gz" -f $annee, $mm, $j, $h)
    }
}

Write-Host "Destination : $dest"
Write-Host ("Fichiers attendus : {0}" -f $attendus.Count)
Write-Host ""

$ok = 0; $telecharges = 0; $echecs = @()
$i = 0

foreach ($f in $attendus) {
    $i++
    $url = "https://dumps.wikimedia.org/other/pageviews/$annee/$Mois/$f"
    $chemin = Join-Path $dest $f
    $prefixe = "[{0,3}/{1}] {2}" -f $i, $attendus.Count, $f

    # Taille de reference cote serveur
    try {
        $head = Invoke-WebRequest -Uri $url -Method Head -UseBasicParsing -TimeoutSec 60
        $taille = [int64]$head.Headers['Content-Length']
    } catch {
        Write-Host "$prefixe  HEAD echoue, ignore"
        $echecs += $f
        continue
    }

    # Deja present et complet ?
    if (Test-Path $chemin) {
        if ((Get-Item $chemin).Length -eq $taille) {
            Write-Host "$prefixe  deja complet"
            $ok++
            continue
        }
        Remove-Item $chemin -Force   # partiel ou concatene : on repart de zero
    }

    try {
        Invoke-WebRequest -Uri $url -OutFile $chemin -UseBasicParsing -TimeoutSec 900
        $reelle = (Get-Item $chemin).Length
        if ($reelle -ne $taille) {
            Remove-Item $chemin -Force
            throw "taille $reelle attendue $taille"
        }
        Write-Host ("$prefixe  OK ({0:N1} Mo)" -f ($taille / 1MB))
        $ok++; $telecharges++
    } catch {
        Write-Host "$prefixe  ECHEC : $($_.Exception.Message)"
        if (Test-Path $chemin) { Remove-Item $chemin -Force }
        $echecs += $f
    }
}

Write-Host ""
Write-Host "================ BILAN ================"
Write-Host ("complets      : {0}/{1}" -f $ok, $attendus.Count)
Write-Host ("telecharges   : {0}" -f $telecharges)
Write-Host ("echecs        : {0}" -f $echecs.Count)
if ($echecs.Count -gt 0) {
    Write-Host "Relance le script : seuls les manquants seront repris."
    $echecs | ForEach-Object { Write-Host "  - $_" }
}
$total = (Get-ChildItem "$dest\*.gz" | Measure-Object Length -Sum).Sum
Write-Host ("volume total  : {0:N2} Go" -f ($total / 1GB))
