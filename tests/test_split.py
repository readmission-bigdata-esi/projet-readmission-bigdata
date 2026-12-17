"""Le découpage doit être déterministe et fait PAR PATIENT (aucune fuite)."""
import ast

from conftest import source


def _litteral(chemin, nom):
    """Lit une constante, y compris dans une affectation multiple (a, b = 70, 80)."""
    arbre = ast.parse(source(chemin))
    for noeud in ast.walk(arbre):
        if not isinstance(noeud, ast.Assign):
            continue
        try:
            valeurs = ast.literal_eval(noeud.value)
        except ValueError:  # ex. CLEAN_PATH = os.getenv(...)
            continue
        for cible in noeud.targets:
            if isinstance(cible, ast.Name) and cible.id == nom:
                return valeurs
            if isinstance(cible, ast.Tuple):
                noms = [e.id for e in cible.elts if isinstance(e, ast.Name)]
                if nom in noms:
                    return valeurs[noms.index(nom)]
    raise AssertionError(f"{nom} introuvable dans {chemin}")


def test_seuils_et_hash_patient():
    assert _litteral("batch/ml_commun.py", "SEUIL_VALIDATION") == 70
    assert _litteral("batch/ml_commun.py", "SEUIL_TEST") == 80
    texte = source("batch/ml_commun.py")
    arbre = ast.parse(texte)
    fonction = next(n for n in arbre.body
                    if isinstance(n, ast.FunctionDef) and n.name == "seau_patient")
    corps = ast.get_source_segment(texte, fonction)
    assert "xxhash64" in corps and "pmod" in corps and "patient_nbr" in corps


def test_decoupage_n_est_pas_aleatoire():
    texte = source("batch/ml_decoupage.py")
    assert "mc.seau_patient(" in texte
    assert "< mc.SEUIL_VALIDATION" in texte
    assert ">= mc.SEUIL_VALIDATION" in texte and "< mc.SEUIL_TEST" in texte
    assert ">= mc.SEUIL_TEST" in texte
    assert ".sample(" not in texte and "rand(" not in texte
    assert 'drop("seau")' in texte      # colonne technique non écrite dans les jeux
    assert "Patients présents dans deux jeux" in texte
