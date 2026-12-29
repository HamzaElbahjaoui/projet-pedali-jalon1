"""Copie les couches Bronze, Silver et Gold dans le bucket S3 `lake`, puis liste son contenu."""
import re
import sys
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote
from xml.sax.saxutils import unescape

from pipeline_streaming import CKPT_DIR, GOLD_DIR, LAKE

S3 = "http://minio:9090"


def appel(methode, chemin, corps=None):
    r = urllib.request.Request(S3 + chemin, data=corps, method=methode)
    return urllib.request.urlopen(r, timeout=30).read()


try:
    appel("PUT", "/lake")
except urllib.error.HTTPError as e:
    if e.code != 409:                 # 409 : le bucket existe déjà
        raise

# clé dans le bucket -> fichier local (des checkpoints, seulement les offsets et les commits)
fichiers = {f.relative_to(LAKE).as_posix(): f for c in ("bronze", "silver", "gold") for f in (LAKE / c).rglob("*")
            if f.is_file() and not f.name.endswith(".crc")}
fichiers |= {"gold/" + f.relative_to(GOLD_DIR).as_posix(): f for f in GOLD_DIR.rglob("*")
             if f.is_file() and not f.name.endswith(".crc")}
fichiers |= {"checkpoints/" + f.relative_to(CKPT_DIR).as_posix(): f for d in ("offsets", "commits")
             for f in CKPT_DIR.glob(f"*/{d}/[0-9]*")}


def contenu():
    """Liste récursive du bucket : clé -> (date, taille), comme `mc ls --recursive`."""
    out, suite = {}, ""
    while True:
        x = appel("GET", "/lake?list-type=2&max-keys=1000" + suite).decode()
        for bloc in re.findall(r"<Contents>(.*?)</Contents>", x, re.S):
            champ = lambda n: re.search(f"<{n}>(.*?)</{n}>", bloc, re.S).group(1)
            out[unescape(champ("Key"))] = (champ("LastModified")[:19].replace("T", " "), int(champ("Size")))
        t = re.search(r"<NextContinuationToken>(.*?)</NextContinuationToken>", x)
        if not t:
            return out
        suite = "&continuation-token=" + quote(t.group(1), safe="")


def envoyer(cle):
    appel("PUT", "/lake/" + quote(cle), fichiers[cle].read_bytes())


deja = set(contenu())
a_faire = [k for k in fichiers if k not in deja]
with ThreadPoolExecutor(8) as ex:
    list(ex.map(envoyer, a_faire))
    # fichiers remplacés depuis la dernière copie
    list(ex.map(lambda k: appel("DELETE", "/lake/" + quote(k)), deja - set(fichiers)))
presents = contenu()
print(f"{len(a_faire)} fichiers envoyés. Contenu du bucket lake :")
for dossier, n in sorted(Counter("/".join(k.split("/")[:2]) for k in presents).items()):
    print(f"  lake/{dossier}/ : {n} fichiers")
if "--liste" in sys.argv:
    print("\nListe récursive de lake/ (date UTC, taille en octets, fichier) :")
    for cle, (date, taille) in sorted(presents.items()):
        print(f"[{date}] {taille:>9} {cle}")
