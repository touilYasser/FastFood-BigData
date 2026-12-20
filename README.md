# FastFood.ma — Écosystème Big Data 2

Projet EMSI 2026-2027 réalisé par Yasser Touil et Badr Eddine Benouari, encadré par Meryem Ennakri.

Le pipeline lit les commandes dans Kafka, les traite avec Spark et stocke les données dans MinIO en couches Bronze, Silver et Gold.

## Démarrage

Prérequis de démonstration : Docker Desktop avec environ 8 Go de mémoire, Bash et Make. Sous Windows, utiliser WSL ou Git Bash avec Make disponible.

```bash
make history
make up
make upload
```

Spark Master est accessible sur http://localhost:8080, Jupyter sur http://localhost:8888 et MinIO sur http://localhost:9001. La Spark UI de l’application active est disponible sur http://localhost:4040.

## Exécuter les parties

```bash
make part1
UI_HOLD=120 make part2
UI_HOLD=120 make part3
make part4
```

Pour le streaming, démarrer le producteur dans un terminal, puis lancer `make part5` dans un autre. Arrêter la partie 5 avant de lancer `make part6`.

```bash
docker compose --profile producer up -d producer
make part5
make part6
```

Le watermark par défaut est de 10 minutes. Pour une démonstration plus rapide, lancer `bash scripts/run.sh part6_pipeline.py --watermark '2 minutes'`. Conserver le même watermark et les mêmes checkpoints lors d’une reprise.

## Vérifier les résultats

```bash
make mc
make verify-avant
make kafka-offsets
```

Pour démontrer la reprise, arrêter la partie 6, laisser le producteur tourner 120 secondes, relancer la partie 6 avec la même configuration et exécuter `make verify-apres`. Les résultats de la démonstration sont dans `results/restart_avant.json` et `results/restart_apres.json`.

Le rapport figure dans `rapport_BigData_FastFood.pdf`. Les captures obligatoires sont dans `captures_ecran/`.

Pour arrêter les services tout en conservant les volumes, utiliser `docker compose --profile producer stop`.
