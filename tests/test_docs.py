"""Cohérence documentaire : liens valides et état des livrables à jour."""
import re

from conftest import RACINE, source

LIEN = re.compile(r"\[[^\]]*\]\(([^)\s]+)\)")


def test_liens_locaux_du_readme_existent():
    texte = source("README.md")
    manquants = []
    for cible in LIEN.findall(texte):
        if cible.startswith(("http://", "https://", "mailto:", "#")):
            continue
        chemin = (RACINE / cible.split("#")[0]).resolve()
        if not chemin.is_file():
            manquants.append(cible)
    assert not manquants, f"liens morts dans README.md : {manquants}"


def test_readme_reflete_l_avancement_reel():
    texte = source("README.md")
    assert "à venir" not in texte                       # L4 n'est plus annoncé comme futur
    assert "Livrable 3 (en cours)" not in texte         # L3 est terminé
    assert "## 8. Livrable 4 — Inférence en temps réel et analyse prescriptive" in texte
    assert "## 12. Tests automatisés" in texte
    assert "Tâches restantes" not in texte              # version finale : plus de liste de tâches


def test_sections_et_fichiers_de_tests_referenced():
    assert (RACINE / "tests/README.md").is_file()
    assert (RACINE / "pytest.ini").is_file()
    assert "tests/" in source("README.md")
