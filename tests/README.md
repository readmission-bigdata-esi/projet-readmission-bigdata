# Tests automatisés

Suite ajoutée pour verrouiller les contrats du projet : schéma d'événement,
découpage par patient, metadata du modèle, contrat PostgreSQL du livrable 4,
liens de documentation et comportement PySpark sur un petit jeu synthétique.

## Lancer les tests

```bash
python -m pip install -r tests/requirements.txt          # pytest uniquement
python -m pytest -m "not integration"                    # tests rapides (~1 s)

# Facultatif : tests d'intégration PySpark local (Java 17 requis, ~1 min)
python -m pip install -r tests/requirements-integration.txt
python -m pytest                                         # rapides + intégration
```

Sous Windows (PowerShell), remplacer `python` par `py -3`.

Les tests d'intégration utilisent `pytest.importorskip("pyspark.ml")` : sans
PySpark installé, ils sont **ignorés** et non comptés comme des échecs.

## Ce qui est couvert

| Fichier | Contrôle |
|---|---|
| `test_schema.py` | `?`/vide/`NA` → `null`, typage entier, clé `patient_nbr`, parité des schémas producteur / streaming |
| `test_split.py` | seuils 70/80, hachage `xxhash64` par patient, aucun découpage aléatoire |
| `test_modele.py` | `metadata.json` (seuil, niveaux, actions), `prediction = p1 >= seuil`, colonnes du contrat d'inférence |
| `test_contrat_l4.py` | présence de `init_livrable4.sql`, colonnes `predictions_lot`, trigger de déduplication, captures `4a_*` |
| `test_docs.py` | tous les liens locaux du README existent, §8 et §12 présents |
| `test_integration.py` | fuite patient avec `seau_patient`, pipeline ML sur données synthétiques, `predire()` (seuils/niveaux/renommage de la cible) |

## État connu

Les trois captures du job d'inférence sur le cluster sont versionnées dans
`docs/captures/` et intégrées au README. Un test normal vérifie la présence des
trois fichiers ; la suite ne comporte plus d'échec attendu (`xfail`) pour ce
livrable.

`infra/postgres/init_livrable4.sql` est désormais livré : le test qui le
contrôlait est un test normal (et vérifie les 12 colonnes et le trigger).
