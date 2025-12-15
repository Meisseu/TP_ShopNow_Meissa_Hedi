# Script de démo automatisée - génère des événements de test
Write-Host "=== Démo ShopNow+ ===" -ForegroundColor Cyan
Write-Host ""

# Vérifier qu'on est dans le bon dossier
if (-not (Test-Path ".\front")) {
    Write-Host "Erreur: Exécuter depuis TP_groupe_ecommerce/" -ForegroundColor Red
    exit 1
}

# 1. Initialiser HDFS
Write-Host "[1/4] Initialisation HDFS..." -ForegroundColor Yellow
Set-Location hdfs
& python init_structure.py
Set-Location ..

Start-Sleep -Seconds 2

# 2. Générer des événements de test
Write-Host "`n[2/4] Génération d'événements de test..." -ForegroundColor Yellow

$events = @(
    @{type="produit_consulte"; id_produit="p001"; id_client="c123"; canal="web"; timestamp=(Get-Date).ToString("o")},
    @{type="produit_consulte"; id_produit="p002"; id_client="c123"; canal="web"; timestamp=(Get-Date).ToString("o")},
    @{type="article_ajoute_au_panier"; id_produit="p001"; quantite=1; prix_unitaire=1299.99; id_client="c123"; timestamp=(Get-Date).ToString("o")},
    @{type="commande_validee"; id_commande="cmd_001"; id_client="c123"; total_ttc=1299.99; items=@(@{id_produit="p001"; quantite=1; prix=1299.99}); devise="EUR"; timestamp=(Get-Date).ToString("o")},
    @{type="paiement_accepte"; id_paiement="pay_001"; id_commande="cmd_001"; montant=1299.99; statut_paiement="accepte"; timestamp=(Get-Date).ToString("o")},
    @{type="stock_mis_a_jour"; id_produit="p001"; variation=-1; stock_apres=14; motif="commande"; timestamp=(Get-Date).ToString("o")}
)

New-Item -ItemType Directory -Force -Path "data\events" | Out-Null

$dateStr = Get-Date -Format "yyyy-MM-dd"
foreach ($event in $events) {
    $filename = "data\events\$($event.type)_$dateStr.json"
    $event | ConvertTo-Json -Compress | Out-File -Append -Encoding utf8 $filename
    Write-Host "  ✓ $($event.type)" -ForegroundColor Green
}

# Copier aussi dans HDFS brut (simulation ingestion)
Write-Host "`n  Copie vers HDFS brut..." -ForegroundColor Gray
foreach ($event in $events) {
    $topic = switch ($event.type) {
        "produit_consulte" { "catalogue" }
        "article_ajoute_au_panier" { "panier" }
        "commande_validee" { "commandes" }
        "paiement_accepte" { "paiements" }
        "stock_mis_a_jour" { "stocks" }
        default { "autres" }
    }
    
    $hdfsPath = "hdfs\ecommerce\brut\$topic\dt=$dateStr"
    New-Item -ItemType Directory -Force -Path $hdfsPath | Out-Null
    $event | ConvertTo-Json -Compress | Out-File -Append -Encoding utf8 "$hdfsPath\events.json"
}

Write-Host "  ✓ $($events.Count) événements créés" -ForegroundColor Green

Start-Sleep -Seconds 2

# 3. Exécuter job Spark
Write-Host "`n[3/4] Exécution job Spark..." -ForegroundColor Yellow
Set-Location spark

try {
    & python batch_analytics.py
} catch {
    Write-Host "  ⚠️  Installer PySpark: pip install pyspark" -ForegroundColor Yellow
}

Set-Location ..

Start-Sleep -Seconds 2

# 4. Afficher résultats
Write-Host "`n[4/4] Résultats..." -ForegroundColor Yellow

Write-Host "`n  Événements générés:" -ForegroundColor Cyan
Get-ChildItem data\events\*.json | ForEach-Object {
    $lines = (Get-Content $_.FullName | Measure-Object -Line).Lines
    Write-Host "    - $($_.Name): $lines événements" -ForegroundColor Gray
}

Write-Host "`n  HDFS brut:" -ForegroundColor Cyan
Get-ChildItem hdfs\ecommerce\brut -Recurse -Filter "events.json" | ForEach-Object {
    $lines = (Get-Content $_.FullName | Measure-Object -Line).Lines
    Write-Host "    - $($_.Directory.Name): $lines événements" -ForegroundColor Gray
}

if (Test-Path "hdfs\ecommerce\curated") {
    Write-Host "`n  HDFS curated (Parquet):" -ForegroundColor Cyan
    Get-ChildItem hdfs\ecommerce\curated -Recurse -Directory | Where-Object { $_.Name -notmatch "^_" } | ForEach-Object {
        Write-Host "    - $($_.FullName)" -ForegroundColor Gray
    }
}

Write-Host "`n=== Démo terminée ===" -ForegroundColor Green
Write-Host "`nProchaines étapes:" -ForegroundColor Cyan
Write-Host "  1. Ouvrir front\index.html dans un navigateur" -ForegroundColor White
Write-Host "  2. Lancer API: cd back; python api.py" -ForegroundColor White
Write-Host "  3. Consulter GUIDE_EXECUTION.md pour le mode complet avec Kafka" -ForegroundColor White
