# crunch — TP Spark & Monitoring

Pipeline batch Spark sur les pageviews Wikimedia + observabilite Prometheus/Grafana.

## ⚠️ Job `circadian` : spec absente du sujet

Le PDF passe de **4.3 Job monument** a **4.5 script run_job.py** : la section 4.4 qui
definirait `circadian` **n'existe pas**. Or la section 4 annonce « trois jobs PySpark »
et la section 6 liste `circadian` parmi les valeurs de la colonne `job`.

`jobs/circadian.py` implemente donc une **hypothese** : somme des vues fr/fr.m (memes
filtres que top100) **par heure de la journee (0-23), cumulee sur les 7 jours**.
Colonnes : `hour`, `total_views`. **A faire confirmer par l'enseignant** avant de
t'appuyer dessus dans le rapport.

## Arborescence

```
crunch-tp/
├── docker-compose.1w.yml / .2w.yml / .4w.yml   # 3 variantes (1/2/4 workers)
├── conf/                                       # monte sur /opt/spark/conf (ro)
│   ├── spark-defaults.conf                     # event log + metrics
│   ├── metrics.properties                      # sink PrometheusServlet par role
│   └── log4j2.properties                       # sinon Spark log en INFO
├── prometheus/prometheus.{1w,2w,4w}.yml        # cibles adaptees a chaque variante
├── grafana/provisioning/                       # datasource + provider (uid fixe)
├── grafana/dashboards/crunch.json              # le dashboard (5 panels imposes)
├── jobs/lib.py                                 # lecture, nettoyage, manifeste
├── jobs/{top100,monument,circadian}.py
├── run_job.py                                  # execute depuis l'HOTE
├── data/monuments.csv                          # titres exacts valides
├── data/raw/<mois>/*.gz                        # a peupler (168 fichiers, ~5 Go)
├── data/out/                                   # sorties + runs.csv
└── data/spark-events/                          # event logs (History Server)
```

## Correspondance hote / conteneur

| Hote                | Conteneur          | Qui le lit                                  |
|---------------------|--------------------|---------------------------------------------|
| `./data`            | `/work/data`       | jobs (raw, out, spark-events)               |
| `./jobs`            | `/work/jobs`       | `spark-submit`, `--py-files /work/jobs/lib.py` |
| `./conf`            | `/opt/spark/conf`  | master + workers (ro)                       |
| `./prometheus`      | `/etc/prometheus`  | Prometheus (`--config.file=...Nw.yml`)      |
| `./grafana/dashboards` | `/var/lib/grafana/dashboards` | provider Grafana             |

Les jobs utilisent des chemins **absolus** (`/work/data/...`) : le working_dir de
`apache/spark:3.5.1` est `/opt/spark/work-dir`, un chemin relatif ne resoudrait pas
vers le projet.

## 1. Recuperer les donnees (7 jours = 168 fichiers)

PowerShell, avec verification d'integrite (un `.gz` tronque fait echouer tout le job) :

```powershell
$mois = "2026-06"
New-Item -ItemType Directory -Force "data\raw\$mois" | Out-Null
$ProgressPreference = 'SilentlyContinue'
foreach ($d in 1..7) {
  foreach ($h in 0..23) {
    $j = '{0:d2}' -f $d ; $hh = '{0:d2}' -f $h
    $f = "pageviews-2026$('06')$j-${hh}0000.gz"
    $url = "https://dumps.wikimedia.org/other/pageviews/2026/$mois/$f"
    $dst = "data\raw\$mois\$f"
    if (Test-Path $dst) { continue }
    try { Invoke-WebRequest -Uri $url -OutFile $dst -UseBasicParsing -TimeoutSec 600 }
    catch { Write-Warning "echec: $url" ; Remove-Item $dst -EA SilentlyContinue }
  }
}
```

**Important** : ne jamais relancer un telechargement interrompu sans supprimer le
fichier d'abord — `Invoke-WebRequest` peut produire un `.gz` concatene/tronque que
`gzip -t` rejette et qui fait planter Spark. Verification :

```powershell
docker run --rm -v "${PWD}\data:/work/data" apache/spark:3.5.1 `
  sh -c 'for f in /work/data/raw/2026-06/*.gz; do gzip -t "$f" || echo "CORROMPU: $f"; done'
```

## 2. Lancer une variante du cluster

```powershell
docker compose -f docker-compose.1w.yml up -d
python run_job.py check
```

Le sink `PrometheusServlet` natif de Spark (>= 3.0) expose master, workers et
applications sur des chemins dedies (voir `conf/metrics.properties`) ; Prometheus les
scrape directement, sans agent JMX externe. Verifie chaque requete dans Prometheus
(`:9090` → Graph) avant de la mettre dans Grafana, comme demande en section 5.

## 3. Soumettre les jobs

```powershell
python run_job.py top100 2026-06
python run_job.py monument 2026-06 Tour_Eiffel
python run_job.py monument 2026-06 Sagrada_Família
```

`run_job.py` fait un `docker exec crunch-spark-master spark-submit --master
spark://spark-master:7077` — jamais de `local[*]`. Chaque run cree
`data/out/<job>_<timestampUTC>_p<parallelisme>/` et ajoute une ligne a
`data/out/runs.csv`. `lib.output_dir` leve une erreur si le dossier existe deja
(ecrasement interdit, section 6).

## 4. Campagne de 12 runs (section 7)

Ordre impose : les 4 runs sur `1w`, puis `down` / `up` avec `2w`, puis `4w`.
Le champ `parallelism` vient de `spark.sparkContext.defaultParallelism`, donc il
reflete les coeurs reellement vus par Spark (2 / 4 / 8).

Les 12 runs ne portent que sur `top100` et `monument` ; `circadian` n'y figure pas.

## 5. Dashboard Grafana

Provisionne automatiquement (dossier « crunch »). Les 5 panels imposes y sont, plus
un panel coeurs/workers. Les compteurs cAdvisor sont affiches avec `rate()`.

Les requetes filtrent sur `name=~"crunch-spark-.*"` : ce label `name` de cAdvisor
correspond aux `container_name` des compose (`crunch-spark-master`,
`crunch-spark-worker-1`...). Si tu renommes les conteneurs, mets a jour les 3 panels.

## Hypotheses / choix a documenter dans le rapport

- Image `apache/spark:3.5.1` **fournie par l'enseignant** (pas d'image Bitnami :
  le depot Docker Hub `bitnami/spark` a ete retire, les tags sont passes sous
  `bitnamilegacy/`).
- Metriques Spark via le sink natif `PrometheusServlet` plutot qu'un JMX exporter.
- `conf/log4j2.properties` ajoute : monter `./conf` sur `/opt/spark/conf` remplace
  tout le repertoire conf, sans ce fichier la sortie `spark-submit` est en INFO.
- `LANG=C.UTF-8` sur master/workers : sans ca le `sun.jnu.encoding` de la JVM peut
  retomber en ASCII et casser les chemins de sortie accentues (`Sagrada_Família`).
- Les jobs mettent le DataFrame nettoye en cache avant `count()` + `write` : sinon
  les `.gz` sont relus a chaque action et `duration_s` ne mesure plus le calcul.
