# Validation de la reprise Spark

Le pipeline a été arrêté, le producteur Kafka a continué pendant 120 secondes, puis le pipeline a repris avec les mêmes checkpoints. La démonstration utilise un watermark de 2 minutes.

| Mesure | Avant | Après |
|---|---:|---:|
| Lignes Silver | 21 795 | 26 268 |
| Doublons Silver sur (order_id, status) | 0 | 0 |
| Lignes Gold | 20 | 24 |
| Doublons Gold sur (window_start, city) | 0 | 0 |

Le checkpoint Silver contient `commits/18`. Les offsets de fin du batch 18 sont 8693, 8596 et 8593 pour les partitions 0, 1 et 2. Le batch 19 reprend à ces offsets et atteint 8835, 8716 et 8713. Le journal `flux_apres.log` confirme ces bornes.

Les comptages et les offsets confirment la reprise observée. Les événements éliminés par le watermark ou le dédoublonnage restent exclus de Silver.

Les comptages sont conservés dans `results/restart_avant.json` et `results/restart_apres.json`. Le script `scripts/validation_reprise.sh` permet de reproduire la démonstration et ses journaux locaux.
