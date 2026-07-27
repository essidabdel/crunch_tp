# crunch — TP Spark & Monitoring

Pipeline batch Spark sur les pageviews Wikimedia + observabilite Prometheus/Grafana.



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

![alt text](image.png)

![alt text](image-1.png)

![alt text](image-2.png)

![alt text](image-3.png)

top 100:
title,total_views
Soudan_du_Sud,64055
André_Santini,46518
Cookie_(informatique),34747
Diane_Parry,29067
XXX,28614
Maja_Chwalińska,23456
Ligue_des_champions_de_l'UEFA,23311
Edgar_Morin,22508
Karl_Olive,20887
Luis_Enrique,18328
Flavio_Cobolli,15580
Forteresse_de_Beaufort,14452
Zachary_Svajda,13924
Paris_Saint-Germain_Football_Club,12918
Anastasia_Potapova,12912
Anna_Kalinskaya,11712
Coupe_du_monde_de_football_2026,10561
Ousmane_Dembélé,9901
Marquinhos,9715
Callum_Turner,9128
Michel-Ange,8365
Davide_Ancelotti,8311
Dua_Lipa,7263
Élections_consulaires_françaises_de_2026,7256
João_Fonseca,7051
Patrick_Bruel,6968
Désiré_Doué,6790
Aya_Nakamura,6723
Marilyn_Monroe,6691
Nasser_al-Khelaïfi,6628
The_Big_Lebowski,6567
Moïse_Kouamé,6563
YouTube,6547
Achraf_Hakimi,6521
Rafael_Nadal,6409
Sabah_Abouessalam,6316
Gustavo_Kuerten,6234
Victor_Wembanyama,6127
Xenia_Fedorova,6057
Kylian_Mbappé,5729
Alexander_Zverev,5669
Liste_de_sondages_sur_l'élection_présidentielle_française_de_2027,5479
Khvicha_Kvaratskhelia,5303
Internationaux_de_France_de_tennis,5217
Benoît_Magimel,5159
XNXX,5008
L'Été_36_(série_télévisée),4950
Élection_présidentielle_colombienne_de_2026,4938
Aryna_Sabalenka,4830
Nastassja_Kinski,4812
Ligue_des_champions_de_l'UEFA_2025-2026,4763
France,4700
Jeff_Bridges,4590
Ligue_des_champions_de_l'UEFA_2026-2027,4450
Matthieu_Pigasse,4428
Éli_Junior_Kroupi,4355
Arsenal_Football_Club,4335
Matveï_Safonov,4327
Michael_Jackson,4243
Abelardo_de_la_Espriella,4232
Décès_en_mai_2026,4159
Cameroun,4008
Novak_Djokovic,3999
Sa_Majesté_des_mouches,3834
Presnel_Kimpembe,3778
Élection_présidentielle_française_de_2027,3777
Justine_Henin,3760
Naomi_Osaka,3701
Matteo_Berrettini,3677
Euphoria_(série_télévisée),3667
Natacha_Polony,3642
ChatGPT,3615
Clint_Eastwood,3577
Bryan_Bergougnoux,3541
Décès_en_juin_2026,3514
Coupe_du_monde_de_football,3479
Ralf_Schumacher,3472
5G,3435
Cristiano_Ronaldo,3383
Étienne_Bousquet-Cassagne,3383
Issy-les-Moulineaux,3369
Elina_Svitolina,3343
João_Neves,3322
Carlo_Ancelotti,3312
Google,3198
Emmanuel_Macron,3176
"Vitinha_(football,_13-02-2000)",3108
Seth_Gueko,3099
Pakistan,3054
Flavie_Flament,3001
Spider-Noir,2973
Roger_Federer,2954
La_Bataille_de_Gaulle,2937
Gabriel_Attal,2929
Lionel_Messi,2915
Mikel_Arteta,2876
Fête_des_Mères,2872
"Dave_Hilton,_Jr.",2831
Jordan_Bardella,2824
Eva_Son-Forget,2824